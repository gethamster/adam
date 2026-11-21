//! Background tool batches and the executor contract (`harness/background-tools.ts`).

use std::sync::Arc;

use adam_context::load_context;
use adam_definitions::BoxFuture;
use adam_definitions::tool::{ToolError, ToolLabel};
use adam_protocol::JsonValue;
use parking_lot::Mutex;

use crate::error::{HarnessError, HarnessResult};
use crate::execute_tool::{ExecuteInputFn, ToolExecuteOptions};
use crate::handles::prompt::AgentView;
use crate::types::HarnessSession;

/// A tool whose call is admitted as a durable background task.
#[derive(Clone)]
pub struct BackgroundExecutableTool {
    pub label: Option<ToolLabel>,
    pub execute_input: Option<ExecuteInputFn>,
    pub name: String,
    /// Selected agent definition's runtime graph id; absent for authored workflow tools.
    pub node_id: Option<String>,
    /// Registered durable workflow body run by the session-owned task.
    pub workflow_id: String,
}

impl std::fmt::Debug for BackgroundExecutableTool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackgroundExecutableTool")
            .field("name", &self.name)
            .field("workflow_id", &self.workflow_id)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct BackgroundToolCall {
    pub call_id: String,
    pub definition: BackgroundExecutableTool,
    pub input: JsonValue,
}

#[derive(Default)]
struct BatchInner {
    calls: Vec<BackgroundToolCall>,
    tools: indexmap::IndexMap<String, BackgroundExecutableTool>,
}

/// Registered background calls of one model step.
#[derive(Clone, Default)]
pub struct BackgroundToolCallBatch {
    inner: Arc<Mutex<BatchInner>>,
}

impl BackgroundToolCallBatch {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn calls(&self) -> Vec<BackgroundToolCall> {
        self.inner.lock().calls.clone()
    }
    /// Registers one call for a background tool; unknown tools are ignored, a second
    /// registration of the same call is a replay no-op.
    pub fn register(&self, call_id: &str, input: &JsonValue, tool_name: &str) -> HarnessResult<()> {
        let mut inner = self.inner.lock();
        let Some(definition) = inner.tools.get(tool_name).cloned() else {
            return Ok(());
        };
        if let Some(existing) = inner.calls.iter().find(|call| call.call_id == call_id) {
            if existing.definition.name == definition.name
                && existing.definition.workflow_id == definition.workflow_id
            {
                return Ok(());
            }
            return Err(HarnessError::message(format!(
                "Background tool call \"{call_id}\" was registered more than once."
            )));
        }
        inner.calls.push(BackgroundToolCall {
            call_id: call_id.to_string(),
            definition,
            input: input.clone(),
        });
        Ok(())
    }
    pub fn set_tool(&self, name: &str, definition: Option<BackgroundExecutableTool>) {
        let mut inner = self.inner.lock();
        match definition {
            None => {
                inner.tools.shift_remove(name);
            }
            Some(definition) => {
                inner.tools.insert(name.to_string(), definition);
            }
        }
    }
}

/// The `execute` a background workflow-backed tool carries
/// (`execution/tools/workflow/background.ts` `createWorkflowToolBackgroundExecute`).
///
/// The harness requires every background tool to have an executor so its call can be admitted to
/// the coordination batch; the body itself is started by the task runtime through the tool's
/// workflow id, so this placeholder only reports a misrouted inline call.
pub fn create_workflow_tool_background_execute(
    tool_name: &str,
    workflow_id: &str,
) -> crate::execute_tool::HarnessExecuteFn {
    let message = format!(
        "Background workflow tool \"{tool_name}\" must be started by the task runtime ({workflow_id})."
    );
    Arc::new(move |_input, _options| {
        let message = message.clone();
        Box::pin(async move { Err(adam_definitions::tool::ToolError::message(message)) })
    })
}

/// Gives a background workflow-backed definition its placeholder executor when the lowering that
/// built it left `execute` unset (`createWorkflowToolHarnessDefinition`): a delegation tool, a
/// declared-but-unregistered workflow task, or an authored `execution: "background"` tool.
pub fn ensure_workflow_tool_background_execute(
    definition: &mut crate::execute_tool::HarnessToolDefinition,
) {
    if !definition.is_background() || definition.execute.is_some() {
        return;
    }
    let Some(workflow_id) = definition.workflow_id.as_deref() else {
        return;
    };
    definition.execute = Some(create_workflow_tool_background_execute(
        &definition.name,
        workflow_id,
    ));
}

/// What [`create_workflow_tool_harness_definition`] lowers
/// (`WorkflowToolHarnessDefinitionInput`).
pub struct WorkflowToolHarnessDefinitionInput {
    pub definition: crate::execute_tool::HarnessToolDefinition,
    pub execute_input: Option<ExecuteInputFn>,
    /// Selected agent definition's runtime graph id; absent for authored workflow tools.
    pub node_id: Option<String>,
    pub workflow_id: String,
}

/// Lowers a workflow-backed tool onto its harness definition
/// (`execution/tools/workflow/background.ts` `createWorkflowToolHarnessDefinition`): the
/// definition keeps its agent identity and workflow id, a blocking tool loses its inline
/// executor (the coordination step starts its run), and a background tool gets the placeholder
/// executor the harness admits its call through.
pub fn create_workflow_tool_harness_definition(
    input: WorkflowToolHarnessDefinitionInput,
) -> crate::execute_tool::HarnessToolDefinition {
    let mut definition = input.definition;
    definition.execute_input = input.execute_input;
    definition.node_id = input.node_id;
    definition.workflow_id = Some(input.workflow_id.clone());
    definition.execute = if definition.is_background() {
        Some(create_workflow_tool_background_execute(
            &definition.name,
            &input.workflow_id,
        ))
    } else {
        None
    };
    definition
}

/// The JSON object a workflow-backed tool's run receives as its input
/// (`execution/tools/workflow/background.ts` `parseWorkflowToolInput`): anything else cannot
/// cross the run boundary, and the error names the tool.
pub fn parse_workflow_tool_input(
    tool_input: &JsonValue,
    tool_name: &str,
) -> Result<adam_protocol::JsonObject, ToolError> {
    adam_protocol::json_parse::parse_json_object(tool_input).map_err(|_| {
        ToolError::message(format!(
            "Tool \"{tool_name}\" is a workflow, so its parsed input must be a JSON object."
        ))
    })
}

pub fn create_background_tool_call_batch() -> BackgroundToolCallBatch {
    BackgroundToolCallBatch::new()
}

/// Executes admitted background calls; installed per step by the session layer.
pub trait BackgroundToolExecutor: Send + Sync {
    /// Retains only a result owned by this executor's actual native task record. The Session
    /// publishes it after committing the parent index, before releasing the readiness barrier.
    fn defer_task_receipt(&self, _result: &adam_protocol::ActionResultData) -> HarnessResult<bool> {
        Ok(false)
    }

    fn has_pending_tasks(&self) -> bool {
        false
    }
    fn read_agent_views(&self) -> BoxFuture<'_, HarnessResult<Vec<AgentView>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn execute(
        &self,
        batch: BackgroundToolCallBatch,
        definition: BackgroundExecutableTool,
        options: ToolExecuteOptions,
        tool_input: JsonValue,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>>;

    /// Compensates unsettled executions, then records this step's settled task entries onto the
    /// session being persisted (`BackgroundToolExecutionScope.commit`). The default is a no-op:
    /// an executor that never starts anything has nothing to record.
    fn commit(&self, session: HarnessSession) -> BoxFuture<'_, HarnessResult<HarnessSession>> {
        Box::pin(async move { Ok(session) })
    }

    /// Compensates incomplete or (outside turn cancellation) settled executions when the step
    /// fails (`BackgroundToolExecutionScope.rollback`).
    fn rollback<'a>(&'a self, _cause: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    /// [`BackgroundToolExecutor::rollback`] with the harness's own verdict on whether the cause
    /// is a turn cancellation (`isTurnCancellation(cause)`), which decides whether settled tasks
    /// are compensated (their runs killed) or retained (they are already running).
    fn rollback_cause<'a>(&'a self, cause: &'a str, turn_cancellation: bool) -> BoxFuture<'a, ()> {
        let _ = turn_cancellation;
        self.rollback(cause)
    }

    /// What a successful commit would have produced when turn cancellation raced a successfully
    /// delegated task (`readRetainedBackgroundToolResult`); `None` when nothing was retained.
    fn retained_background_tool_result(
        &self,
    ) -> Option<(HarnessSession, Vec<crate::types::StartedBackgroundTask>)> {
        None
    }

    /// Attaches `backgroundTasks` / `backgroundTaskSession` to the step result
    /// (`BackgroundToolExecutionScope.decorate`).
    fn decorate(&self, result: crate::types::StepResult) -> crate::types::StepResult {
        result
    }
}

adam_context::context_key!(
    transient
    /// The per-step background executor; "no task runtime active" stays a runtime condition.
    pub static BACKGROUND_TOOL_EXECUTOR_KEY: Arc<dyn BackgroundToolExecutor> = "eve.internal.backgroundToolExecution"
);

pub async fn execute_background_tool_call(
    batch: BackgroundToolCallBatch,
    definition: BackgroundExecutableTool,
    options: ToolExecuteOptions,
    tool_input: JsonValue,
) -> Result<JsonValue, ToolError> {
    let executor = {
        let ctx = load_context().map_err(|error| ToolError::message(error.to_string()))?;
        let guard = ctx.lock();
        adam_context::ContextReaderExt::require(&*guard, &BACKGROUND_TOOL_EXECUTOR_KEY)
            .map_err(|error| ToolError::message(error.to_string()))?
            .clone()
    };
    executor
        .execute(batch, definition, options, tool_input)
        .await
}

/// The installed executor, when a task step is active.
pub fn current_background_tool_executor() -> Option<Arc<dyn BackgroundToolExecutor>> {
    let ctx = adam_context::current_context()?;
    let guard = ctx.lock();
    adam_context::ContextReaderExt::get(&*guard, &BACKGROUND_TOOL_EXECUTOR_KEY).cloned()
}

#[cfg(test)]
mod workflow_tool_definition_tests {
    //! `execution/tools/workflow/background.test.ts`.

    use super::*;
    use crate::execute_tool::{HarnessToolDefinition, ToolExecutionMode};
    use serde_json::json;

    #[test]
    fn preserves_agent_identity_on_workflow_backed_tools() {
        let mut definition = HarnessToolDefinition::new(
            "research",
            "Delegate research.",
            json!({ "type": "object" })
                .as_object()
                .cloned()
                .unwrap_or_default(),
        );
        definition.execution = Some(ToolExecutionMode::Background);
        let lowered = create_workflow_tool_harness_definition(WorkflowToolHarnessDefinitionInput {
            definition,
            execute_input: None,
            node_id: Some("subagents/research".into()),
            workflow_id: "workflow//eve//subagentToolExecuteWorkflow".into(),
        });
        assert_eq!(lowered.node_id.as_deref(), Some("subagents/research"));
        assert_eq!(
            lowered.workflow_id.as_deref(),
            Some("workflow//eve//subagentToolExecuteWorkflow")
        );
        assert!(lowered.execute.is_some());
    }

    #[test]
    fn passes_a_json_object_through() {
        assert_eq!(
            parse_workflow_tool_input(&json!({ "service": "api" }), "deploy").unwrap(),
            json!({ "service": "api" }).as_object().cloned().unwrap()
        );
    }

    #[test]
    fn rejects_an_input_that_cannot_cross_the_run_boundary_naming_the_tool() {
        // eve also rejects `new Date(0)` and `undefined`, which have no JSON value to arrive as.
        for input in [json!("api"), json!(42), JsonValue::Null, json!(["api"])] {
            let error = parse_workflow_tool_input(&input, "deploy").expect_err("not an object");
            assert!(
                error.to_string().contains(
                    "Tool \"deploy\" is a workflow, so its parsed input must be a JSON object"
                ),
                "{error}"
            );
        }
    }
}
