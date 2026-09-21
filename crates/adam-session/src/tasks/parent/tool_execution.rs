//! Makes background tool work transactional with the harness step
//! (`execution/tasks/parent/tool-execution.ts` `BackgroundToolExecutionScope` +
//! `backgroundToolExecutionProvider`, folded with the replay-stable identity of
//! `execution/tasks/parent/delegate.ts` `prepareBackgroundTask` and the subagent projection of
//! `execution/tasks/parent/subagent-task-projection.ts`).
//!
//! When the model calls a background tool (a subagent delegation, or an authored
//! `execution: "background"` tool), the tool does real work mid-step: it derives the task's
//! replay-stable identity, starts the durable [`crate::tools::workflow::workflow::workflow_tool_run_workflow`]
//! run that owns it, and returns a `{status: "working", taskId}` receipt as the tool's own
//! result — all inside the same harness step the model call belongs to. This module is that
//! step-scoped executor, installed under [`adam_harness::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY`]
//! by [`BackgroundToolExecutionProvider`] for the duration of one step.
//!
//! Simplifications against eve's fuller semantics (tracked for a follow-up pass):
//! - No `ready` / `reject-dispatch` handshake: the run starts its body immediately rather than
//!   waiting for the parent step to commit first. A step that fails after starting a background
//!   run best-effort cancels it in [`BackgroundToolExecutionScope::rollback`] instead of the run
//!   never having started.
//! - A continuation call (an `agentId` already present in the tool input) claims the existing
//!   agent handle but does not implement the busy/steer path a second call to the same running
//!   agent would take (`steerBackgroundAgent`); it fails instead.
//! - `TaskAgentDispatchContext` is anonymous rather than capturing the active session's auth and
//!   dynamic-subagent selections.
//! - Remote/dynamic subagent mode resolution (`readSubagentTaskMode`) is not ported; every
//!   subagent task is projected as `mode: "local"`.

use std::sync::Arc;

use adam_context::provider::{FrameworkContextProvider, ProviderResult};
use adam_context::{ContextReaderExt, SharedContext};
use adam_definitions::tool::ToolError;
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::background_tools::{
    BackgroundExecutableTool, BackgroundToolCallBatch, BackgroundToolExecutor,
};
use adam_harness::emission_state::get_harness_emission_state;
use adam_harness::execute_tool::ToolExecuteOptions;
use adam_harness::handles::operation_id::derive_agent_operation_id;
use adam_harness::handles::store::{
    AgentHandleStoreCommand, AgentHandleStoreCommandResult, AgentIdentity, ExpectedTarget,
    derive_agent_id, get_agent_handle_store, write_handles,
};
use adam_harness::handles::transitions::apply_task_agent_handle_command;
use adam_harness::types::{HarnessSession, StartedBackgroundTask, StepResult};
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::{
    JsonObject, JsonValue, SessionAuth, SessionTurn, TaskMetadata, WorkflowToolExecution,
    WorkflowToolRunControlMessage, WorkflowToolRunOwner,
};
use adam_tasks::task_id::{
    DeriveTaskIdInput, DeriveTaskInboxTokenInput, derive_task_id, derive_task_inbox_token,
};
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
    WorkflowToolRunAddress, WorkflowToolRunOrigin, register_workflow_tool_run,
};
use adam_workflow::{StartOptions, WorkflowCtx};
use parking_lot::Mutex;

use crate::tools::workflow::start::workflow_tool_run_workflow_id;
use crate::tools::workflow::types::{WorkflowToolRunInput, WorkflowToolRunSession};

/// The framework background-tool-execution provider (`backgroundToolExecutionProvider`).
///
/// Carries the active session's [`WorkflowCtx`] as a plain field rather than through the context
/// container: the executor it installs must start a new durable run mid-step, which needs a real
/// `WorkflowCtx`, and the container's context-key machinery has no slot for a live, unserializable
/// handle supplied by the step's own caller (only for step-local values a provider's own `create`
/// derives) — `BACKGROUND_TOOL_EXECUTOR_KEY` below only ever needs to hold the resulting executor.
#[derive(Clone)]
pub struct BackgroundToolExecutionProvider {
    pub workflow_ctx: WorkflowCtx,
}

impl FrameworkContextProvider<HarnessSession, StepResult> for BackgroundToolExecutionProvider {
    fn key_name(&self) -> &str {
        adam_harness::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY.name()
    }

    fn create<'a>(
        &'a self,
        ctx: &'a SharedContext,
        session: &'a HarnessSession,
    ) -> BoxFuture<'a, Result<Option<ProviderResult<HarnessSession>>, BoxError>> {
        Box::pin(async move {
            let scope: Arc<dyn BackgroundToolExecutor> = Arc::new(
                BackgroundToolExecutionScope::new(session.clone(), self.workflow_ctx.clone()),
            );
            ctx.lock().set_virtual_context(
                &adam_harness::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY,
                scope,
            );
            Ok(Some(ProviderResult::created()))
        })
    }

    fn commit<'a>(
        &'a self,
        ctx: &'a SharedContext,
        session: HarnessSession,
    ) -> BoxFuture<'a, Result<HarnessSession, BoxError>> {
        Box::pin(async move {
            let executor = ctx
                .lock()
                .get(&adam_harness::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY)
                .cloned();
            match executor {
                Some(executor) => executor
                    .commit(session)
                    .await
                    .map_err(|error| BoxError::from(error.to_string())),
                None => Ok(session),
            }
        })
    }

    fn rollback<'a>(
        &'a self,
        ctx: &'a SharedContext,
        cause: &'a BoxError,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(async move {
            let executor = ctx
                .lock()
                .get(&adam_harness::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY)
                .cloned();
            if let Some(executor) = executor {
                executor.rollback(&cause.to_string()).await;
            }
            Ok(())
        })
    }

    fn decorate_step_result<'a>(
        &'a self,
        ctx: &'a SharedContext,
        result: StepResult,
    ) -> BoxFuture<'a, Result<StepResult, BoxError>> {
        Box::pin(async move {
            let executor = ctx
                .lock()
                .get(&adam_harness::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY)
                .cloned();
            Ok(match executor {
                Some(executor) => executor.decorate(result),
                None => result,
            })
        })
    }
}

/// One background call's bookkeeping through this step.
struct Record {
    call_id: String,
    settled: bool,
    task: Option<BackgroundWorkflowToolRun>,
}

struct Inner {
    agent_handle_session: HarnessSession,
    agent_handles_changed: bool,
    records: Vec<Record>,
}

/// The per-step background executor (`BackgroundToolExecutionScope`).
pub struct BackgroundToolExecutionScope {
    initial_session: HarnessSession,
    workflow_ctx: WorkflowCtx,
    inner: Mutex<Inner>,
}

impl BackgroundToolExecutionScope {
    pub fn new(initial_session: HarnessSession, workflow_ctx: WorkflowCtx) -> Self {
        Self {
            inner: Mutex::new(Inner {
                agent_handle_session: initial_session.clone(),
                agent_handles_changed: false,
                records: Vec::new(),
            }),
            initial_session,
            workflow_ctx,
        }
    }

    /// Applies every settled record (and any agent-handle change) onto `session`.
    fn apply(&self, session: &HarnessSession) -> Result<HarnessSession, ToolError> {
        let inner = self.inner.lock();
        let mut next = session.clone();
        for record in &inner.records {
            let Some(task) = &record.task else { continue };
            if !record.settled {
                continue;
            }
            let state = register_workflow_tool_run(next.state.as_ref(), task.clone().into())
                .map_err(|error| ToolError::message(error.to_string()))?;
            next = next.with_state(state);
        }
        if inner.agent_handles_changed {
            let handles = get_agent_handle_store(inner.agent_handle_session.state.as_ref())
                .map_err(|error| ToolError::message(error.to_string()))?
                .map(|store| store.handles)
                .unwrap_or_default();
            next = write_handles(&next, handles)
                .map_err(|error| ToolError::message(error.to_string()))?;
        }
        Ok(next)
    }

    fn decorate_fields(&self) -> Option<(HarnessSession, Vec<StartedBackgroundTask>)> {
        let tasks: Vec<StartedBackgroundTask> = {
            let inner = self.inner.lock();
            inner
                .records
                .iter()
                .filter_map(|record| {
                    let task = record.task.as_ref()?;
                    if !record.settled {
                        return None;
                    }
                    Some(StartedBackgroundTask {
                        call_id: Some(record.call_id.clone()),
                        task_inbox_token: task.address.hook_token.clone(),
                        task_id: task.task.task_id.clone(),
                        task_run_id: task.address.run_id.clone(),
                    })
                })
                .collect()
        };
        let agent_handles_changed = self.inner.lock().agent_handles_changed;
        if tasks.is_empty() && !agent_handles_changed {
            return None;
        }
        let session = self.apply(&self.initial_session).ok()?;
        Some((session, tasks))
    }

    async fn start(
        &self,
        definition: BackgroundExecutableTool,
        options: ToolExecuteOptions,
        tool_input: JsonValue,
    ) -> Result<JsonValue, ToolError> {
        let workflow_ctx = self.workflow_ctx.clone();

        let call_id = options.tool_call_id.clone();
        let mut input_object = match &tool_input {
            JsonValue::Object(object) => object.clone(),
            _ => JsonObject::new(),
        };

        let emission = get_harness_emission_state(self.initial_session.state.as_ref());
        let parent_turn_id = adam_harness::active_turn_id::active_turn_id(&emission);
        let parent_session_id = self.initial_session.session_id.clone();
        let task_id = derive_task_id(DeriveTaskIdInput {
            call_id: &call_id,
            parent_session_id: &parent_session_id,
            parent_turn_id: &parent_turn_id,
        });

        let mut receipt_agent_id: Option<String> = None;
        let metadata = if let Some(node_id) = definition.node_id.clone() {
            let continuation = input_object
                .get("agentId")
                .and_then(JsonValue::as_str)
                .filter(|id| !id.trim().is_empty())
                .map(str::to_string);
            match continuation {
                Some(agent_id) => {
                    // Continuing an existing agent: claim its handle. The busy/steer path a
                    // second concurrent call would take is not ported; it fails instead.
                    let operation_id =
                        derive_agent_operation_id(&call_id, &parent_session_id, &parent_turn_id);
                    let claimed =
                        self.apply_agent_handle_command(AgentHandleStoreCommand::Claim {
                            agent_id: agent_id.clone(),
                            expected_target: ExpectedTarget::Local,
                            call_id: Some(call_id.clone()),
                            invoked_name: definition.name.clone(),
                            operation_id,
                            owner_id: task_id.clone(),
                        })?;
                    if !matches!(
                        claimed,
                        AgentHandleStoreCommandResult::Ready { handle: Some(_) }
                    ) {
                        return Err(ToolError::message(format!(
                            "Agent \"{agent_id}\" is not available for a new call."
                        )));
                    }
                    receipt_agent_id = Some(agent_id.clone());
                    subagent_metadata(&agent_id, &definition.name)
                }
                None => {
                    let operation_id =
                        derive_agent_operation_id(&call_id, &parent_session_id, &parent_turn_id);
                    let agent_id = derive_agent_id(&definition.name, &operation_id);
                    let identity = AgentIdentity {
                        id: agent_id.clone(),
                        name: definition.name.clone(),
                        node_id,
                    };
                    let reserved =
                        self.apply_agent_handle_command(AgentHandleStoreCommand::Reserve {
                            identity,
                            operation_id,
                            call_id: Some(call_id.clone()),
                            owner_id: task_id.clone(),
                        })?;
                    if !matches!(reserved, AgentHandleStoreCommandResult::Ready { .. }) {
                        return Err(ToolError::message(
                            "Agent handle store rejected the start operation.",
                        ));
                    }
                    input_object.remove("agentId");
                    receipt_agent_id = Some(agent_id.clone());
                    subagent_metadata(&agent_id, &definition.name)
                }
            }
        } else {
            TaskMetadata {
                kind: "tool".into(),
                name: definition.name.clone(),
                extra: JsonObject::new(),
            }
        };

        let hook_token = derive_task_inbox_token(DeriveTaskInboxTokenInput {
            parent_continuation_token: &self.initial_session.continuation_token,
            task_id: &task_id,
        });
        let owner = WorkflowToolRunOwner {
            inbox: session_inbox_hook_token(&session_command_hook_token(&parent_session_id)),
        };
        let run_input = WorkflowToolRunInput {
            call_id: call_id.clone(),
            execute_input: definition
                .execute_input
                .as_ref()
                .map(|f| f(&JsonValue::Object(input_object.clone()))),
            hook_token: hook_token.clone(),
            input: input_object.clone(),
            owner,
            session: WorkflowToolRunSession {
                auth: SessionAuth::default(),
                id: parent_session_id.clone(),
                parent: None,
                turn: SessionTurn {
                    id: parent_turn_id.clone(),
                    sequence: emission.sequence,
                },
            },
            step_index: emission.step_index,
            tool_name: definition.name.clone(),
            workflow_id: definition.workflow_id.clone(),
            execution: WorkflowToolExecution::Background,
            task_id: Some(task_id.clone()),
            initial_view: Some(adam_protocol::TaskView {
                task_id: task_id.clone(),
                metadata: metadata.clone(),
                usage: None,
                state: adam_protocol::TaskViewState::Working,
            }),
        };
        let payload = serde_json::to_value(&run_input)
            .map_err(|error| ToolError::message(error.to_string()))?;
        let started = workflow_ctx
            .step(
                "startBackgroundWorkflowToolRun",
                payload,
                |step, input| async move {
                    let handle = step
                        .engine()
                        .start(
                            &workflow_tool_run_workflow_id(),
                            input,
                            StartOptions::default(),
                        )
                        .await
                        .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                    Ok(JsonValue::String(handle.run_id().to_string()))
                },
            )
            .await
            .map_err(|error| ToolError::message(error.to_string()))?;
        let run_id = started.as_str().unwrap_or_default().to_string();
        tracing::debug!(
            task_id = %task_id,
            run_id = %run_id,
            hook_token = %hook_token,
            tool_name = %definition.name,
            "started a background workflow tool run"
        );

        let task = BackgroundWorkflowToolRun {
            call_id: call_id.clone(),
            tool_name: definition.name.clone(),
            origin: WorkflowToolRunOrigin {
                turn_id: parent_turn_id.clone(),
                step_index: emission.step_index,
            },
            address: WorkflowToolRunAddress { run_id, hook_token },
            task: WorkflowTaskPayload::new(
                task_id.clone(),
                metadata,
                TaskAgentDispatchContext::anonymous(),
            ),
            extra: JsonObject::new(),
        };
        self.inner.lock().records.push(Record {
            call_id: call_id.clone(),
            settled: true,
            task: Some(task),
        });

        let mut receipt = JsonObject::new();
        receipt.insert("status".into(), JsonValue::String("working".into()));
        receipt.insert("taskId".into(), JsonValue::String(task_id));
        if let Some(agent_id) = receipt_agent_id {
            receipt.insert("agentId".into(), JsonValue::String(agent_id));
        }
        Ok(JsonValue::Object(receipt))
    }

    fn apply_agent_handle_command(
        &self,
        command: AgentHandleStoreCommand,
    ) -> Result<AgentHandleStoreCommandResult, ToolError> {
        let mut inner = self.inner.lock();
        let (result, session) =
            apply_task_agent_handle_command(&inner.agent_handle_session, &command)
                .map_err(|error| ToolError::message(error.to_string()))?;
        if session != inner.agent_handle_session {
            inner.agent_handle_session = session;
            inner.agent_handles_changed = true;
        }
        Ok(result)
    }
}

fn subagent_metadata(agent_id: &str, name: &str) -> TaskMetadata {
    let mut extra = JsonObject::new();
    extra.insert("agentId".into(), JsonValue::String(agent_id.to_string()));
    // Remote/dynamic subagent mode resolution is not ported; every subagent task this executor
    // starts is projected as local.
    extra.insert("mode".into(), JsonValue::String("local".into()));
    TaskMetadata {
        kind: "subagent".into(),
        name: name.to_string(),
        extra,
    }
}

impl BackgroundToolExecutor for BackgroundToolExecutionScope {
    fn execute(
        &self,
        _batch: BackgroundToolCallBatch,
        definition: BackgroundExecutableTool,
        options: ToolExecuteOptions,
        tool_input: JsonValue,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        Box::pin(async move { self.start(definition, options, tool_input).await })
    }

    fn commit(
        &self,
        session: HarnessSession,
    ) -> BoxFuture<'_, adam_harness::error::HarnessResult<HarnessSession>> {
        Box::pin(async move {
            self.apply(&session)
                .map_err(|error| adam_harness::error::HarnessError::message(error.to_string()))
        })
    }

    fn rollback<'a>(&'a self, cause: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let records: Vec<BackgroundWorkflowToolRun> = {
                let inner = self.inner.lock();
                inner
                    .records
                    .iter()
                    .filter_map(|record| record.task.clone())
                    .collect()
            };
            if records.is_empty() {
                return;
            }
            let workflow_ctx = self.workflow_ctx.clone();
            for task in records {
                let payload = serde_json::to_value(WorkflowToolRunControlMessage::Cancel {
                    reason: cause.to_string(),
                })
                .unwrap_or(JsonValue::Null);
                let step_payload = serde_json::json!({
                    "token": task.address.hook_token,
                    "payload": payload,
                });
                let result = workflow_ctx
                    .step(
                        "cancelBackgroundWorkflowToolRun",
                        step_payload,
                        |step, input| async move {
                            let token = input
                                .get("token")
                                .and_then(JsonValue::as_str)
                                .unwrap_or_default()
                                .to_string();
                            let payload = input.get("payload").cloned().unwrap_or(JsonValue::Null);
                            // Best-effort: the run may already have ended, in which case there is
                            // nothing left to compensate.
                            let _ = step.engine().resume_hook(&token, payload).await;
                            Ok(JsonValue::Null)
                        },
                    )
                    .await;
                if let Err(error) = result {
                    tracing::warn!(
                        task_id = %task.task.task_id,
                        %error,
                        "failed to cancel a background task started by a step that failed"
                    );
                }
            }
        })
    }

    fn decorate(&self, result: StepResult) -> StepResult {
        match self.decorate_fields() {
            None => result,
            Some((session, tasks)) => StepResult {
                background_task_session: Some(session),
                background_tasks: Some(tasks),
                ..result
            },
        }
    }
}
