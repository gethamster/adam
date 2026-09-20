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

pub fn create_background_tool_call_batch() -> BackgroundToolCallBatch {
    BackgroundToolCallBatch::new()
}

/// Executes admitted background calls; installed per step by the session layer.
pub trait BackgroundToolExecutor: Send + Sync {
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
