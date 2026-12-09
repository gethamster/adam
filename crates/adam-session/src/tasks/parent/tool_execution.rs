//! Makes background tool work transactional with the harness step
//! (`execution/tasks/parent/tool-execution.ts`: `BackgroundToolExecutionScope` +
//! `backgroundToolExecutionProvider`).
//!
//! When the model calls a background tool (a subagent delegation, or an authored
//! `execution: "background"` tool), the tool does real external work mid-step — it derives the
//! task's replay-stable identity ([`crate::tasks::parent::delegate::prepare_background_task`]),
//! starts the durable [`crate::tools::workflow::workflow::workflow_tool_run_workflow`] run that
//! owns it, and returns a `{status: "working", taskId}` receipt — while the step itself can
//! still fail. This provider scopes that work to the step so it either lands with the step or is
//! compensated with it.
//!
//! Lifetime: one [`BackgroundToolExecutionScope`] per step. `create` runs before the authored
//! callback; exactly one of `commit` or `rollback` settles the scope afterwards;
//! `decorate_step_result` runs last, only after a successful commit.
//!
//! - `commit` — step succeeded. Compensates executions that never settled, then records the task
//!   entries onto the session being persisted.
//! - `rollback` — step failed. Compensates incomplete executions, and settled ones too — unless
//!   the cause is turn cancellation: those tasks are already running, so they are retained for
//!   [`read_retained_background_tool_result`] instead of killed.
//! - `decorate_step_result` — attaches `backgroundTasks` and `backgroundTaskSession` to the
//!   [`StepResult`] so the turn loop keeps tracking the spawned tasks after the step returns.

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
use adam_harness::handles::prompt::{AgentAvailability, AgentTaskStatus, AgentView};
use adam_harness::handles::store::{
    AgentHandle, AgentHandleStoreCommand, AgentHandleStoreCommandResult, ExpectedTarget,
    get_agent_handle_store, write_handles,
};
use adam_harness::handles::transitions::apply_task_agent_handle_command;
use adam_harness::types::{HarnessSession, StartedBackgroundTask, StepResult};
use adam_protocol::activity::{ActivityWorkIdentityV1, ActivityWorkKind};
use adam_protocol::inbox::{session_command_hook_token, session_inbox_hook_token};
use adam_protocol::{
    ActivityObserverConfig, JsonObject, JsonValue, SessionAuth, SessionTurn, TaskMetadata,
    WorkflowToolExecution, WorkflowToolRunOwner,
};
use adam_tasks::workflow_tool_runs::{
    BackgroundWorkflowToolRun, find_background_workflow_tool_run,
    get_background_workflow_tool_runs, register_workflow_tool_run,
};
use adam_workflow::{StartOptions, WorkflowCtx};
use parking_lot::Mutex;

use crate::agent_handle_errors::{
    AGENT_BUSY, AGENT_MISMATCH, AGENT_UNREACHABLE, format_agent_busy_message,
};
use crate::tasks::parent::delegate::{
    PrepareBackgroundTaskInput, create_task_agent_dispatch_context, prepare_background_task,
    reject_delegated_dispatch,
};
use crate::tasks::parent::run_parent::wait_for_task_command_owner;
use crate::tasks::parent::steer_seam::background_agent_steerer;
use crate::tasks::parent::subagent_task_projection::{
    ProjectSubagentTaskInput, SubagentTaskProjection, project_subagent_task,
};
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
            // `resolveWorkflowAgentMetadata(input.ctx)`: the callable-agent snapshot every
            // background run this step starts carries into its body as `ctx.agents()`.
            let agents = crate::tools::workflow::agent_metadata::resolve_workflow_agent_metadata(
                &ctx.lock(),
            );
            let scope: Arc<dyn BackgroundToolExecutor> = Arc::new(
                BackgroundToolExecutionScope::new(session.clone(), self.workflow_ctx.clone())
                    .with_agents(agents)
                    .with_provider_context(ctx),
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
                let message = cause.to_string();
                executor
                    .rollback_cause(&message, is_turn_cancellation_message(&message))
                    .await;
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

/// Whether a step-failure message is the harness's own turn cancellation
/// (`isTurnCancellation(cause)`), which the provider sees only as a string once the cause has
/// crossed the framework-provider boundary as a `BoxError`.
fn is_turn_cancellation_message(message: &str) -> bool {
    message.contains("The turn was cancelled.")
        || message.contains("The user declined a fresh session token budget.")
}

/// One background call's bookkeeping through this step
/// (`BackgroundToolExecutionRecord`).
struct Record {
    tool_name: String,
    reference: bool,
    receipt: Option<adam_protocol::ActionResultData>,
    turn_id: String,
    step_index: u64,
    call_id: String,
    /// A continuation call's claim on an existing agent handle.
    claim: Option<RecordClaim>,
    /// A fresh call's reservation of a newly minted agent handle.
    reservation: Option<RecordReservation>,
    settled: bool,
    task: Option<BackgroundWorkflowToolRun>,
}

struct RecordClaim {
    task_id: String,
}

struct RecordReservation {
    agent_id: String,
}

struct Inner {
    agent_handle_session: HarnessSession,
    agent_handles_changed: bool,
    records: Vec<Record>,
    /// Results of calls already executed in this step, so a replayed execute is a no-op
    /// (eve's `executions` map).
    executed: std::collections::HashMap<String, JsonValue>,
    retained: bool,
}

/// The per-step background executor (`BackgroundToolExecutionScope`).
pub struct BackgroundToolExecutionScope {
    /// `resolveWorkflowAgentMetadata` as the step's context saw it.
    agents: std::collections::BTreeMap<String, adam_definitions::tool::WorkflowAgentMetadata>,
    /// The step's live context: the subagent projection, the dispatch identity and steering all
    /// read it.
    context: Option<SharedContext>,
    /// The context owns its installed provider; its back-reference must not own the context.
    provider_context: Option<std::sync::Weak<Mutex<adam_context::ContextContainer>>>,
    initial_session: HarnessSession,
    workflow_ctx: WorkflowCtx,
    inner: Mutex<Inner>,
}

impl BackgroundToolExecutionScope {
    pub fn new(initial_session: HarnessSession, workflow_ctx: WorkflowCtx) -> Self {
        Self {
            agents: std::collections::BTreeMap::new(),
            context: None,
            provider_context: None,
            inner: Mutex::new(Inner {
                agent_handle_session: initial_session.clone(),
                agent_handles_changed: false,
                records: Vec::new(),
                executed: std::collections::HashMap::new(),
                retained: false,
            }),
            initial_session,
            workflow_ctx,
        }
    }

    /// Installs the callable-agent snapshot every run this scope starts hands its body.
    pub fn with_agents(
        mut self,
        agents: std::collections::BTreeMap<String, adam_definitions::tool::WorkflowAgentMetadata>,
    ) -> Self {
        self.agents = agents;
        self
    }

    /// Installs the step's live context.
    pub fn with_context(mut self, context: SharedContext) -> Self {
        self.context = Some(context);
        self
    }

    fn with_provider_context(mut self, context: &SharedContext) -> Self {
        self.provider_context = Some(Arc::downgrade(context));
        self
    }

    fn live_context(&self) -> Option<SharedContext> {
        self.context.clone().or_else(|| {
            self.provider_context
                .as_ref()
                .and_then(std::sync::Weak::upgrade)
        })
    }

    /// What a successful commit would have produced, when turn cancellation raced a successfully
    /// delegated task (`retainedResult`).
    pub fn retained_result(&self) -> Option<(HarnessSession, Vec<StartedBackgroundTask>)> {
        // Reads `retained` and drops the guard before calling `decorate_fields`, which takes its
        // own lock on `inner` — chaining `.lock().retained.then(...)` in one expression would
        // keep this call's guard alive for the whole `.then(...)`, so `decorate_fields`'s lock
        // would deadlock against it (`parking_lot::Mutex` is not reentrant). Found by
        // `crates/adam-session/tests/tasks_parent_tool_execution.rs`'s
        // `does_not_compensate_the_pre_existing_task_on_rollback_turn_cancellation`, which hung
        // the test process on this exact path (a turn-cancelled rollback with a settled record
        // sets `retained = true`, and the test then calls `retained_result()`).
        let retained = self.inner.lock().retained;
        retained.then(|| self.decorate_fields()).flatten()
    }

    /// Applies every settled record (and any agent-handle change) onto `session` (`apply`).
    fn apply(&self, session: &HarnessSession) -> Result<HarnessSession, ToolError> {
        let inner = self.inner.lock();
        let mut next = session.clone();
        for record in inner.records.iter() {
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
        let (tasks, agent_handles_changed) = {
            let inner = self.inner.lock();
            let tasks: Vec<StartedBackgroundTask> = inner
                .records
                .iter()
                .filter_map(|record| {
                    let task = record.task.as_ref()?;
                    if !record.settled {
                        return None;
                    }
                    Some(StartedBackgroundTask {
                        reference: record.reference,
                        receipt: record.receipt.clone(),
                        call_id: Some(record.call_id.clone()),
                        task_inbox_token: task.address.hook_token.clone(),
                        task_id: task.task.task_id.clone(),
                        task_run_id: task.address.run_id.clone(),
                    })
                })
                .collect();
            (tasks, inner.agent_handles_changed)
        };
        if tasks.is_empty() && !agent_handles_changed {
            return None;
        }
        let session = self.apply(&self.initial_session).ok()?;
        Some((session, tasks))
    }

    /// One background call, from the model's tool call to its `{status: "working"}` receipt
    /// (`start` + `startTask`).
    async fn start(
        &self,
        definition: BackgroundExecutableTool,
        options: ToolExecuteOptions,
        tool_input: JsonValue,
    ) -> Result<JsonValue, ToolError> {
        // Pin the live context for this operation, including detached completion. A scope whose
        // owning step already ended cannot silently become an anonymous dispatch.
        let context = self.live_context();
        if self.provider_context.is_some() && context.is_none() {
            return Err(ToolError::message(
                "The background tool's step context has ended.",
            ));
        }
        let call_id = options.tool_call_id.clone();
        let mut input_object = adam_harness::background_tools::parse_workflow_tool_input(
            &tool_input,
            &definition.name,
        )?;

        let emission = get_harness_emission_state(self.initial_session.state.as_ref());
        let parent_turn_id = adam_harness::active_turn_id::active_turn_id(&emission);
        let parent_session_id = self.initial_session.session_id.clone();

        // `projectSubagentTask`: a delegation tool carries a node id; an authored background
        // tool does not and is projected as a plain `tool` task.
        let mut projection = definition.node_id.as_deref().map(|node_id| {
            self.project(
                &input_object,
                &definition.name,
                node_id,
                &call_id,
                &parent_session_id,
                &parent_turn_id,
            )
        });
        // A continuation naming an agent this session has never held starts fresh instead.
        if let Some(current) = &projection
            && current.identity.is_none()
            && !self.has_agent_handle(&current.agent_id)
        {
            input_object.remove("agentId");
            projection = definition.node_id.as_deref().map(|node_id| {
                self.project(
                    &input_object,
                    &definition.name,
                    node_id,
                    &call_id,
                    &parent_session_id,
                    &parent_turn_id,
                )
            });
        }
        let mut metadata = match &projection {
            Some(projection) => projection.metadata(),
            None => TaskMetadata {
                kind: "tool".into(),
                name: definition.name.clone(),
                extra: JsonObject::new(),
            },
        };

        let dispatch_context = match &context {
            Some(ctx) => {
                let guard = ctx.lock();
                create_task_agent_dispatch_context(&guard, read_session_auth(&guard))
            }
            None => adam_tasks::workflow_tool_runs::TaskAgentDispatchContext::anonymous(),
        };
        // `deriveBackgroundTaskActivityObserver`: an observed parent hands the task a work
        // identity of its own, parented to the step's work and labelled by the tool's start label.
        let activity_label = definition
            .label
            .as_ref()
            .and_then(|label| label.start.as_ref())
            .map(|start| {
                adam_harness::presentation_text::normalize_presentation_text(&start(&tool_input))
            })
            .filter(|label| !label.is_empty());
        let activity_observer = context.as_ref().and_then(|ctx| {
            ctx.lock()
                .get(&adam_context::keys::ACTIVITY_OBSERVER_KEY)
                .cloned()
        });
        let activity_observer = derive_background_task_activity_observer(
            activity_observer.as_ref(),
            BackgroundTaskActivityInput {
                call_id: &call_id,
                label: activity_label,
                name: &metadata.name,
                parent_session_id: &parent_session_id,
                parent_turn_id: &parent_turn_id,
                root_session_id: self
                    .initial_session
                    .root_session_id
                    .as_deref()
                    .unwrap_or(&parent_session_id),
            },
        );
        let mut task = prepare_background_task(PrepareBackgroundTaskInput {
            call_id: &call_id,
            dispatch_context,
            metadata: metadata.clone(),
            parent_session_id: &parent_session_id,
            parent_step_index: Some(emission.step_index),
            parent_turn_id: &parent_turn_id,
            session: &self.initial_session,
        });
        task.task.activity_work_identity = activity_observer
            .as_ref()
            .and_then(|observer| observer.work_identity.clone());
        let task_id = task.task.task_id.clone();

        // The record joins the ledger before anything external happens, so a failure between
        // here and settlement is still compensated.
        let record_index = {
            let mut inner = self.inner.lock();
            inner.records.push(Record {
                tool_name: definition.name.clone(),
                reference: false,
                receipt: None,
                turn_id: parent_turn_id.clone(),
                step_index: emission.step_index,
                call_id: call_id.clone(),
                claim: None,
                reservation: None,
                settled: false,
                task: None,
            });
            inner.records.len() - 1
        };

        let mut receipt_agent_id: Option<String> = None;
        if let Some(projection) = &mut projection {
            match &mut projection.identity {
                // Fresh agent: reserve its handle under this task's ownership.
                Some(identity) => {
                    let current_session = self.inner.lock().agent_handle_session.clone();
                    let has_handle = get_agent_handle_store(current_session.state.as_ref())
                        .map_err(|error| ToolError::message(error.to_string()))?
                        .is_some_and(|store| {
                            store
                                .handles
                                .iter()
                                .any(|handle| handle.identity().id == identity.identity.id)
                        });
                    if projection.mode
                        == crate::tasks::parent::subagent_task_projection::SubagentTaskMode::Remote
                        && !has_handle
                    {
                        let context = context.as_ref().ok_or_else(|| {
                            ToolError::message(
                                "Fresh remote preparation requires its native context.",
                            )
                        })?;
                        let runtime =
                            crate::child_session_runtime::child_session_runtime(&context.lock());
                        *identity = runtime
                            .prepare_background_agent_start(
                                context,
                                &current_session,
                                &task_id,
                                identity,
                            )
                            .await
                            .map_err(|error| ToolError::message(error.to_string()))?;
                        projection.agent_id.clone_from(&identity.identity.id);
                    }
                    let reserved =
                        self.apply_agent_handle_command(AgentHandleStoreCommand::Reserve {
                            identity: identity.identity.clone(),
                            operation_id: identity.operation.id().to_string(),
                            call_id: Some(call_id.clone()),
                            owner_id: task_id.clone(),
                        })?;
                    if !matches!(reserved, AgentHandleStoreCommandResult::Ready { .. }) {
                        return Err(ToolError::message(format!(
                            "Agent handle store rejected start operation \"{}\".",
                            identity.operation.id()
                        )));
                    }
                    self.inner.lock().records[record_index].reservation = Some(RecordReservation {
                        agent_id: identity.identity.id.clone(),
                    });
                }
                // Continuation: claim the existing handle, or steer the agent that is busy on
                // an unsettled task of this same subagent.
                None => {
                    let operation_id =
                        adam_harness::handles::operation_id::derive_agent_operation_id(
                            &call_id,
                            &parent_session_id,
                            &parent_turn_id,
                        );
                    let claim = self.apply_agent_handle_command(AgentHandleStoreCommand::Claim {
                        agent_id: projection.agent_id.clone(),
                        expected_target: match projection.mode {
                            crate::tasks::parent::subagent_task_projection::SubagentTaskMode::Remote => {
                                ExpectedTarget::Remote
                            }
                            crate::tasks::parent::subagent_task_projection::SubagentTaskMode::Local => {
                                ExpectedTarget::Local
                            }
                        },
                        call_id: Some(call_id.clone()),
                        invoked_name: projection.name.clone(),
                        operation_id,
                        owner_id: task_id.clone(),
                    })?;
                    if let AgentHandleStoreCommandResult::Busy { handle } = &claim
                        && let AgentHandle::Claimed {
                            owner_id, identity, ..
                        } = handle
                        && self.is_steerable_owner(owner_id, &identity.id, &identity.name)
                        && let Some(entry) = self.find_owner_task(owner_id)
                    {
                        self.steer(handle, &call_id, &input_object)
                            .await
                            .map_err(ToolError::message)?;
                        // A steered call settles without a task of its own: the running task
                        // absorbed the new instruction.
                        {
                            let mut inner = self.inner.lock();
                            inner.records[record_index].settled = true;
                            inner.records[record_index].reference = true;
                            inner.records[record_index].task = Some(entry.clone());
                        }
                        let mut receipt = JsonObject::new();
                        receipt.insert("agentId".into(), JsonValue::String(identity.id.clone()));
                        receipt.insert(
                            "taskId".into(),
                            JsonValue::String(entry.task.task_id.clone()),
                        );
                        receipt.insert("status".into(), JsonValue::String("working".into()));
                        return Ok(JsonValue::Object(receipt));
                    }
                    if !matches!(
                        claim,
                        AgentHandleStoreCommandResult::Ready {
                            handle: Some(AgentHandle::Claimed { .. })
                        }
                    ) {
                        return Err(agent_claim_error(&projection.agent_id, &claim));
                    }
                    self.inner.lock().records[record_index].claim = Some(RecordClaim {
                        task_id: task_id.clone(),
                    });
                }
            }
            receipt_agent_id = Some(projection.agent_id.clone());
            metadata = projection.metadata();
            task.task.metadata = metadata.clone();
        }

        let owner = WorkflowToolRunOwner {
            inbox: session_inbox_hook_token(&session_command_hook_token(&parent_session_id)),
        };
        let channel_context = self
            .context
            .as_ref()
            .map(|context| {
                let context = context.lock();
                if context
                    .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
                    .is_none()
                {
                    Ok(None)
                } else {
                    crate::tools::channel_to::capture(
                        &context,
                        &parent_session_id,
                        &parent_turn_id,
                        &call_id,
                    )
                    .map(|snapshot| Some(Box::new(snapshot)))
                }
            })
            .transpose()
            .map_err(|error: crate::error::SessionError| ToolError::message(error.to_string()))?
            .flatten();
        let run_input = WorkflowToolRunInput {
            channel_context,
            agents: self.agents.clone(),
            call_id: call_id.clone(),
            execute_input: definition
                .execute_input
                .as_ref()
                .map(|f| f(&JsonValue::Object(input_object.clone()))),
            hook_token: task.address.hook_token.clone(),
            input: input_object.clone(),
            owner,
            session: WorkflowToolRunSession {
                auth: self.session_auth(),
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
            activity_observer,
        };
        let payload = serde_json::to_value(&run_input)
            .map_err(|error| ToolError::message(error.to_string()))?;
        let workflow_ctx = self.workflow_ctx.clone();
        workflow_ctx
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

        // `waitForTaskCommandOwner`: the run that claimed the replay-stable inbox token owns the
        // task, which may not be the run this step just started (a replay converges on the
        // first). Its `ready` handshake is the parent's admission, sent again after the parent
        // commits (`acknowledgeDelegatedTasksStep`) — the owner tolerates both.
        let run_id = wait_for_task_command_owner(&self.workflow_ctx, &task.address.hook_token)
            .await
            .map_err(|error| ToolError::message(error.to_string()))?
            .ok_or_else(|| {
                ToolError::message(format!(
                    "Task run for \"{task_id}\" never claimed its command inbox."
                ))
            })?;
        tracing::debug!(
            task_id = %task_id,
            run_id = %run_id,
            hook_token = %task.address.hook_token,
            tool_name = %definition.name,
            "started a background workflow tool run"
        );

        let task = BackgroundWorkflowToolRun {
            address: adam_tasks::workflow_tool_runs::WorkflowToolRunAddress {
                run_id,
                ..task.address
            },
            ..task
        };
        {
            let mut inner = self.inner.lock();
            inner.records[record_index].task = Some(task);
            inner.records[record_index].settled = true;
        }

        let mut receipt = JsonObject::new();
        receipt.insert("status".into(), JsonValue::String("working".into()));
        receipt.insert("taskId".into(), JsonValue::String(task_id));
        if let Some(agent_id) = receipt_agent_id {
            receipt.insert("agentId".into(), JsonValue::String(agent_id));
        }
        Ok(JsonValue::Object(receipt))
    }

    fn project(
        &self,
        input: &JsonObject,
        name: &str,
        node_id: &str,
        call_id: &str,
        parent_session_id: &str,
        parent_turn_id: &str,
    ) -> SubagentTaskProjection {
        let empty = adam_context::ContextContainer::new();
        let context = self.live_context();
        let guard = context.as_ref().map(|ctx| ctx.lock());
        let container: &adam_context::ContextContainer = match &guard {
            Some(guard) => guard,
            None => &empty,
        };
        project_subagent_task(ProjectSubagentTaskInput {
            ctx: container,
            input,
            name,
            node_id,
            call_id,
            parent_session_id,
            parent_turn_id,
        })
    }

    fn session_auth(&self) -> SessionAuth {
        match self.live_context() {
            None => SessionAuth::default(),
            Some(ctx) => read_session_auth(&ctx.lock()),
        }
    }

    fn has_agent_handle(&self, agent_id: &str) -> bool {
        let inner = self.inner.lock();
        get_agent_handle_store(inner.agent_handle_session.state.as_ref())
            .ok()
            .flatten()
            .is_some_and(|store| {
                store
                    .handles
                    .iter()
                    .any(|handle| handle.identity().id == agent_id)
            })
    }

    /// Whether the busy owner is an unsettled subagent task of this same agent, which a second
    /// call steers rather than rejects.
    fn is_steerable_owner(&self, owner_id: &str, agent_id: &str, agent_name: &str) -> bool {
        let Some(entry) = self.find_owner_task(owner_id) else {
            return false;
        };
        entry.task.metadata.kind == "subagent"
            && entry
                .task
                .metadata
                .extra
                .get("agentId")
                .and_then(JsonValue::as_str)
                == Some(agent_id)
            && entry.task.metadata.name == agent_name
            && entry.task.outcome.is_none()
    }

    fn find_owner_task(&self, owner_id: &str) -> Option<BackgroundWorkflowToolRun> {
        let inner = self.inner.lock();
        find_background_workflow_tool_run(inner.agent_handle_session.state.as_ref(), owner_id)
            .ok()
            .flatten()
    }

    async fn steer(
        &self,
        handle: &AgentHandle,
        call_id: &str,
        input: &JsonObject,
    ) -> Result<(), String> {
        let steerer = background_agent_steerer().ok_or_else(|| {
            "Steering a background agent requires the subagent runtime.".to_string()
        })?;
        let session = self.inner.lock().agent_handle_session.clone();
        let Some(context) = self.live_context() else {
            return Err("Steering a background agent requires the step context.".into());
        };
        steerer
            .steer(&context, handle, call_id, input, &session)
            .await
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

    /// Undoes the external work of the given records, newest first (`compensate`): the task run
    /// is told its dispatch was rejected, and any handle claim or reservation is released.
    async fn compensate(&self, indexes: Vec<usize>, cause: &str) {
        for index in indexes.into_iter().rev() {
            let (task, claim, reservation) = {
                let inner = self.inner.lock();
                let record = &inner.records[index];
                if record.reference {
                    continue;
                }
                (
                    record.task.clone(),
                    record.claim.as_ref().map(|claim| claim.task_id.clone()),
                    record.reservation.as_ref().map(|r| r.agent_id.clone()),
                )
            };
            if let Some(task) = &task {
                let error = serde_json::json!({
                    "code": "PARENT_STEP_FAILED",
                    "message": cause,
                });
                if let Err(error) = reject_delegated_dispatch(&self.workflow_ctx, task, error).await
                {
                    tracing::warn!(
                        task_id = %task.task.task_id,
                        %error,
                        "failed to reject the dispatch of a task started by a failed step"
                    );
                }
            }
            if let Some(task_id) = claim {
                let _ = self.apply_agent_handle_command(AgentHandleStoreCommand::ReleaseOwner {
                    owner_id: task_id,
                });
            }
            if let (Some(agent_id), Some(task)) = (reservation, &task) {
                let _ = self.apply_agent_handle_command(AgentHandleStoreCommand::Remove {
                    agent_id,
                    owner_id: task.task.task_id.clone(),
                });
            }
        }
    }

    fn record_indexes(&self, settled: bool) -> Vec<usize> {
        self.inner
            .lock()
            .records
            .iter()
            .enumerate()
            .filter(|(_, record)| record.settled == settled)
            .map(|(index, _)| index)
            .collect()
    }
}

/// What [`derive_background_task_activity_observer`] derives one task's work identity from.
struct BackgroundTaskActivityInput<'a> {
    call_id: &'a str,
    label: Option<String>,
    name: &'a str,
    parent_session_id: &'a str,
    parent_turn_id: &'a str,
    root_session_id: &'a str,
}

/// The observer config a background task reports under, or `None` when the parent is not
/// observed (`deriveBackgroundTaskActivityObserver`, `execution/activity-work.ts`). A parent with
/// no work identity of its own is treated as its root turn.
fn derive_background_task_activity_observer(
    activity_observer: Option<&ActivityObserverConfig>,
    input: BackgroundTaskActivityInput<'_>,
) -> Option<ActivityObserverConfig> {
    let observer = activity_observer?;
    let parent_work = observer
        .work_identity
        .clone()
        .unwrap_or_else(|| ActivityWorkIdentityV1 {
            extra: Default::default(),
            call_id: None,
            id: derive_root_turn_activity_work_id(input.parent_session_id, input.parent_turn_id),
            kind: ActivityWorkKind::RootTurn,
            label: None,
            name: None,
            parent_id: None,
            root_session_id: input.root_session_id.to_string(),
            root_turn_id: input.parent_turn_id.to_string(),
            session_id: Some(input.parent_session_id.to_string()),
            turn_id: Some(input.parent_turn_id.to_string()),
        });
    Some(ActivityObserverConfig {
        sink: observer.sink.clone(),
        // `deriveChildWorkIdentity({ kind: "task", .. })`.
        work_identity: Some(ActivityWorkIdentityV1 {
            extra: Default::default(),
            call_id: Some(input.call_id.to_string()),
            id: format!(
                "work:{}",
                adam_harness::handles::operation_id::derive_agent_operation_id(
                    input.call_id,
                    input.parent_session_id,
                    input.parent_turn_id,
                )
            ),
            kind: ActivityWorkKind::Task,
            label: input.label,
            name: Some(input.name.to_string()),
            parent_id: Some(parent_work.id),
            root_session_id: parent_work.root_session_id,
            root_turn_id: parent_work.root_turn_id,
            session_id: None,
            turn_id: None,
        }),
    })
}

/// `root:<sha256(JSON.stringify([sessionId, turnId]))>` (`deriveRootTurnActivityWorkId`).
pub(crate) fn derive_root_turn_activity_work_id(session_id: &str, turn_id: &str) -> String {
    use sha2::Digest;
    let tuple = serde_json::json!([session_id, turn_id]);
    let digest = sha2::Sha256::digest(tuple.to_string().as_bytes());
    format!("root:{}", hex::encode(digest))
}

/// The session auth one dispatch context carries (`buildCallbackContext().session.auth`).
fn read_session_auth(ctx: &adam_context::ContextContainer) -> SessionAuth {
    SessionAuth {
        current: ctx.get(&adam_context::keys::AUTH_KEY).cloned().flatten(),
        initiator: ctx
            .get(&adam_context::keys::INITIATOR_AUTH_KEY)
            .cloned()
            .flatten(),
    }
}

/// The structured error a rejected claim raises (`throwAgentClaimError`).
fn agent_claim_error(agent_id: &str, result: &AgentHandleStoreCommandResult) -> ToolError {
    let body = match result {
        AgentHandleStoreCommandResult::Mismatch { .. } => serde_json::json!({
            "code": AGENT_MISMATCH,
            "message": format!(
                "Agent \"{agent_id}\" no longer matches this subagent definition. Start a new agent instead."
            ),
        }),
        AgentHandleStoreCommandResult::Busy { handle } => serde_json::json!({
            "code": AGENT_BUSY,
            "message": format_agent_busy_message(
                agent_id,
                &handle.identity().name,
                match handle {
                    AgentHandle::Claimed { owner_id, .. }
                    | AgentHandle::Reserved { owner_id, .. } => Some(owner_id.as_str()),
                    _ => None,
                },
            ),
        }),
        _ => serde_json::json!({
            "code": AGENT_UNREACHABLE,
            "message": format!("Agent with id \"{agent_id}\" is no longer reachable."),
        }),
    };
    ToolError::message(serde_json::to_string(&body).unwrap_or_default())
}

/// Returns what a successful commit would have produced when turn cancellation raced a
/// successfully delegated task (`readRetainedBackgroundToolResult`).
pub fn read_retained_background_tool_result(
    ctx: &SharedContext,
) -> Option<(HarnessSession, Vec<StartedBackgroundTask>)> {
    let executor = ctx
        .lock()
        .get(&adam_harness::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY)
        .cloned()?;
    executor.retained_background_tool_result()
}

impl BackgroundToolExecutor for BackgroundToolExecutionScope {
    fn defer_task_receipt(
        &self,
        result: &adam_protocol::ActionResultData,
    ) -> adam_harness::HarnessResult<bool> {
        let mut inner = self.inner.lock();
        let Some(index) = inner.records.iter().position(|record| {
            record.settled && record.call_id == result.result.call_id() && record.task.is_some()
        }) else {
            return Ok(false);
        };
        let expected = inner.executed.get(result.result.call_id()).cloned();
        let record = &mut inner.records[index];
        let task = record.task.as_mut().expect("matched native task");
        if result.task.is_some()
            || result.status != adam_protocol::ActionResultStatus::Completed
            || result.result.parent_call_id().is_some()
            || result.turn_id != record.turn_id
            || result.step_index != record.step_index
            || !matches!(&result.result, adam_protocol::RuntimeActionResult::ToolResult(value)
                if value.tool_name == record.tool_name && Some(&value.output) == expected.as_ref())
        {
            return Err(adam_harness::HarnessError::message(
                "Task receipt does not match its native invocation.",
            ));
        }
        let mut receipt = result.clone();
        receipt.task = Some(Box::new(adam_protocol::TaskCallLifecycle {
            kind: task.task.metadata.kind.clone(),
            session_id: self.initial_session.session_id.clone(),
            turn_id: record.turn_id.clone(),
            call_id: record.call_id.clone(),
            owner_turn_id: task.origin.turn_id.clone(),
            owner_call_id: task.call_id.clone(),
            task_id: task.task.task_id.clone(),
            phase: adam_protocol::TaskCallPhase::Receipt,
        }));
        if record
            .receipt
            .as_ref()
            .is_some_and(|previous| previous != &receipt)
        {
            return Err(adam_harness::HarnessError::message(
                "Task receipt changed its native invocation.",
            ));
        }
        record.receipt = Some(receipt.clone());
        if record.reference {
            if !task.task.references.contains(&receipt) {
                task.task.references.push(receipt);
            }
        } else {
            task.task.receipt = Some(receipt);
        }
        Ok(true)
    }

    fn has_pending_tasks(&self) -> bool {
        // An unreadable registry cannot establish that a scheduled owner may finish.
        let persisted_pending =
            get_background_workflow_tool_runs(self.initial_session.state.as_ref())
                .map_or(true, |entries| {
                    entries.iter().any(|entry| entry.task.outcome.is_none())
                });
        persisted_pending
            || self
                .inner
                .lock()
                .records
                .iter()
                .any(|record| record.settled && record.task.is_some())
    }

    fn read_agent_views(
        &self,
    ) -> BoxFuture<'_, adam_harness::error::HarnessResult<Vec<AgentView>>> {
        Box::pin(async move {
            let inner = self.inner.lock();
            let handles = get_agent_handle_store(inner.agent_handle_session.state.as_ref())
                .map_err(|error| adam_harness::error::HarnessError::message(error.to_string()))?
                .map(|store| store.handles)
                .unwrap_or_default();
            Ok(handles
                .into_iter()
                .filter_map(|handle| match &handle {
                    AgentHandle::Available { identity, .. } => Some(AgentView {
                        availability: AgentAvailability::Available,
                        id: identity.id.clone(),
                        name: identity.name.clone(),
                        status_line: None,
                        task_id: None,
                        task_status: None,
                    }),
                    AgentHandle::Claimed {
                        identity, owner_id, ..
                    } => Some(AgentView {
                        availability: AgentAvailability::Busy,
                        id: identity.id.clone(),
                        name: identity.name.clone(),
                        status_line: None,
                        task_id: Some(owner_id.clone()),
                        task_status: Some(AgentTaskStatus::Working),
                    }),
                    _ => None,
                })
                .collect())
        })
    }

    fn execute(
        &self,
        batch: BackgroundToolCallBatch,
        definition: BackgroundExecutableTool,
        options: ToolExecuteOptions,
        tool_input: JsonValue,
    ) -> BoxFuture<'_, Result<JsonValue, ToolError>> {
        Box::pin(async move {
            let call_id = options.tool_call_id.clone();
            if let Some(existing) = self.inner.lock().executed.get(&call_id) {
                return Ok(existing.clone());
            }
            if !batch.calls().iter().any(|call| call.call_id == call_id) {
                return Err(ToolError::message(format!(
                    "Background tool call \"{call_id}\" was not registered before execution."
                )));
            }
            let result = self.start(definition, options, tool_input).await?;
            self.inner.lock().executed.insert(call_id, result.clone());
            Ok(result)
        })
    }

    fn commit(
        &self,
        session: HarnessSession,
    ) -> BoxFuture<'_, adam_harness::error::HarnessResult<HarnessSession>> {
        Box::pin(async move {
            let incomplete = self.record_indexes(false);
            if !incomplete.is_empty() {
                self.compensate(
                    incomplete,
                    "Background tool execution did not delegate or complete its task.",
                )
                .await;
            }
            self.apply(&session)
                .map_err(|error| adam_harness::error::HarnessError::message(error.to_string()))
        })
    }

    fn rollback<'a>(&'a self, cause: &'a str) -> BoxFuture<'a, ()> {
        self.rollback_cause(cause, false)
    }

    fn rollback_cause<'a>(&'a self, cause: &'a str, turn_cancellation: bool) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let incomplete = self.record_indexes(false);
            if !incomplete.is_empty() {
                self.compensate(incomplete, cause).await;
            }
            let settled = self.record_indexes(true);
            if settled.is_empty() {
                let handles_changed = self.inner.lock().agent_handles_changed;
                self.inner.lock().retained = handles_changed && turn_cancellation;
                return;
            }
            // Cancellation must not compensate settled records: their tasks are already running.
            if turn_cancellation {
                self.inner.lock().retained = true;
                return;
            }
            self.compensate(settled, cause).await;
        })
    }

    fn retained_background_tool_result(
        &self,
    ) -> Option<(HarnessSession, Vec<StartedBackgroundTask>)> {
        self.retained_result()
    }

    fn decorate(&self, result: StepResult) -> StepResult {
        match self.decorate_fields() {
            None => result,
            Some((session, tasks)) => {
                let mut decorated = result;
                decorated.background_task_session = Some(session);
                decorated.background_tasks = Some(tasks);
                decorated
            }
        }
    }
}
