//! The workflow-tool-run workflow (`execution/tools/workflow/workflow.ts`).
//!
//! One run owns admission, command intake, body execution and settlement for one authored
//! workflow-tool call. It claims its own hook so the owner can cancel it, executes the registered
//! body, and resumes the owner's inbox with the outcome.
//!
//! A *background* run (`workflow-owner-background.ts`) is the session-owned task form: its hook
//! is the task inbox, it waits for the parent's `ready` command before running the body, the
//! new body messages share its task inbox with answers and control; the existing private hook
//! drains already-journaled body messages. Everything the parent must see
//! (agent requests, input requests, authorization events, updates, the terminal task view) is
//! delivered through the parent's session inbox as a task envelope (`tasks/child/notify.ts`), so
//! it queues behind the parent's turns instead of racing them.

use adam_definitions::context::CancelToken;
use adam_protocol::inbox::session_command_hook_token;
use adam_protocol::{
    JsonValue, TaskCommand, TaskRunInboundPayload, TaskView, WorkflowToolExecution,
    WorkflowToolRequest, WorkflowToolRunMessage, WorkflowToolRunOutcome,
    WorkflowToolRunOutcomeMessage, WorkflowToolRunOwner, WorkflowToolRunReport,
    WorkflowToolRunRequestMessage, is_workflow_tool_run_control_message,
};
use adam_tasks::transitions::{TaskTransitionCommand, TaskTransitionResult, apply_task_transition};
use adam_workflow::{HookOptions, WorkflowCtx, WorkflowError};
use futures::FutureExt;

use crate::tasks::child::notify::{TaskParentNotification, notify_task_parent};
use crate::tools::workflow::body::{create_workflow_body_ref, execute_workflow_body};
use crate::tools::workflow::owner_inbox::workflow_tool_run_input_requests;
use crate::tools::workflow::types::WorkflowToolRunInput;

/// eve's `cleanupDeadline`: once a run is cancelled, its body gets
/// [`WORKFLOW_CANCELLATION_CLEANUP_MS`](crate::tools::workflow::cancel::WORKFLOW_CANCELLATION_CLEANUP_MS)
/// of durable time to finish its cleanup before the run stops waiting and settles as cancelled.
/// Without it a body parked on a long sleep kept its run alive until the sleep ended.
#[derive(Default)]
struct CleanupDeadline(Option<std::pin::Pin<Box<adam_workflow::SleepFuture>>>);

impl CleanupDeadline {
    /// Starts the cleanup window the first time the run is seen cancelled.
    fn arm_if_cancelled(&mut self, ctx: &WorkflowCtx, abort: &CancelToken) {
        if self.0.is_none() && abort.is_cancelled() {
            self.0 = Some(Box::pin(ctx.sleep(chrono::Duration::milliseconds(
                crate::tools::workflow::cancel::WORKFLOW_CANCELLATION_CLEANUP_MS,
            ))));
        }
    }

    /// Resolves when the cleanup window has elapsed; never, before the run is cancelled. A sleep
    /// that fails (the run is being torn down) counts as elapsed.
    async fn elapsed(&mut self) {
        match self.0.as_mut() {
            Some(sleep) => {
                let _ = sleep.await;
            }
            None => futures::future::pending::<()>().await,
        }
    }
}

/// Owns one authored workflow-tool call for its whole lifetime.
pub async fn workflow_tool_run_workflow(
    ctx: WorkflowCtx,
    input: JsonValue,
) -> Result<JsonValue, WorkflowError> {
    let input: WorkflowToolRunInput = serde_json::from_value(input).map_err(|error| {
        WorkflowError::failed(format!("invalid workflow tool run input: {error}"))
    })?;
    tracing::debug!(
        run_id = %ctx.run_id(),
        tool_name = %input.tool_name,
        execution = ?input.execution,
        "workflow_tool_run_workflow started executing"
    );
    if input.execution == WorkflowToolExecution::Background
        && let Some(view) = input.initial_view.clone()
    {
        return run_background_owner(ctx, input, view).await;
    }

    let control = ctx.create_hook(HookOptions {
        token: Some(input.hook_token.clone()),
        is_system: true,
        ..Default::default()
    });
    let abort = CancelToken::new();

    // The body runs against the control hook: a cancel that arrives first wins, and the body's
    // own result wins otherwise.
    let body = execute_workflow_body(&ctx, &input, abort.clone()).fuse();
    let mut body = std::pin::pin!(body);
    let mut cleanup_deadline = CleanupDeadline::default();
    // `signal.reason`: the reason the first cancel command carried.
    let mut cancel_reason: Option<String> = None;
    let mut run_cancelled = false;
    let mut interrupted = false;
    let mut commands_open = true;
    let result = loop {
        cleanup_deadline.arm_if_cancelled(&ctx, &abort);
        let mut next = if commands_open {
            futures::future::Either::Left(control.next())
        } else {
            futures::future::Either::Right(futures::future::pending())
        }
        .fuse();
        let mut deadline = std::pin::pin!(cleanup_deadline.elapsed().fuse());
        futures::select_biased! {
            outcome = body => break Some(outcome),
            () = deadline => break None,
            payload = next => {
                match payload {
                    Ok(payload) if is_workflow_tool_run_control_message(&payload) => {
                        if payload.get("kind").and_then(JsonValue::as_str) == Some("cancel") {
                            if !run_cancelled {
                                cancel_reason = payload.get("reason").and_then(JsonValue::as_str).map(str::to_string);
                            }
                            run_cancelled = true;
                        } else if input.execution == WorkflowToolExecution::Blocking {
                            interrupted = true;
                        } else {
                            continue;
                        }
                        abort.cancel();
                    }
                    Ok(_) => {}
                    Err(_) => {
                        // The control channel closed (its hook was disposed or is owned by
                        // another run): stop reading it; the body still owns the outcome.
                        commands_open = false;
                    }
                }
            }
        }
    };
    control.dispose();

    // A turn cancellation wins over interruption and over a body's successful cleanup.
    let outcome = match result {
        _ if run_cancelled || (abort.is_cancelled() && !interrupted) => {
            WorkflowToolRunOutcome::Cancelled {
                reason: Some(
                    cancel_reason.unwrap_or_else(|| "The workflow tool run was cancelled.".into()),
                ),
            }
        }
        Some(result)
            if !interrupted
                || matches!(result.outcome, WorkflowToolRunOutcome::Completed { .. }) =>
        {
            result.outcome
        }
        _ => WorkflowToolRunOutcome::Completed {
            output: serde_json::json!({"interrupted": true}),
        },
    };
    let from = create_workflow_body_ref(&input, &ctx.run_id());
    // `createBlockingWorkflow().handleMessage`: the terminal outcome must reach the waiting turn;
    // only a cancelled outcome may find its owner already gone.
    let if_present = matches!(outcome, WorkflowToolRunOutcome::Cancelled { .. });
    let message = WorkflowToolRunOutcomeMessage {
        from: from.clone(),
        result: outcome.clone(),
    };
    let summary =
        crate::session::delivery_publication::workflow_call_publication::terminal_summary(&message)
            .map_err(|e| WorkflowError::failed(e.to_string()))?;
    ctx.step(
        "recordNativeWorkflowTerminal",
        summary,
        |_step, input| async move { Ok(input) },
    )
    .await?;
    resume_owner_hook_step(
        &ctx,
        &input.owner.inbox,
        serde_json::json!({ "kind": "outcome", "from": from, "result": outcome }),
        if_present,
    )
    .await?;
    Ok(JsonValue::Null)
}

/// `resumeHookStep(token, message, { ifPresent })` for the owner's inbox: a failed resume fails
/// the step, unless `if_present` is set and the owner is simply gone.
async fn resume_owner_hook_step(
    ctx: &WorkflowCtx,
    owner_inbox: &str,
    message: JsonValue,
    if_present: bool,
) -> Result<(), WorkflowError> {
    let payload =
        serde_json::json!({ "inbox": owner_inbox, "message": message, "ifPresent": if_present });
    ctx.step(RESUME_OWNER_HOOK_STEP, payload, |step, input| async move {
        let inbox = input
            .get("inbox")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let if_present = input
            .get("ifPresent")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let message = input.get("message").cloned().unwrap_or(JsonValue::Null);
        match step.engine().resume_hook(&inbox, message).await {
            Ok(_) => Ok(JsonValue::Null),
            Err(error)
                if if_present
                    && crate::tasks::workflow_target::is_task_workflow_target_gone(&error) =>
            {
                Ok(JsonValue::Null)
            }
            Err(error) => Err(adam_workflow::StepError::failed(format!(
                "Failed to deliver the workflow tool run outcome to {inbox}: {error}"
            ))),
        }
    })
    .await?;
    Ok(())
}

/// The run step that sends one message to its owner; its input carries the message.
pub const RESUME_OWNER_HOOK_STEP: &str = "resumeOwnerHook";

/// Resumes the owning session's inbox with one message from this run.
pub async fn send_owner_message(
    ctx: &WorkflowCtx,
    owner_inbox: &str,
    message: JsonValue,
) -> Result<(), WorkflowError> {
    let payload = serde_json::json!({ "inbox": owner_inbox, "message": message });
    ctx.step(RESUME_OWNER_HOOK_STEP, payload, |step, input| async move {
        let inbox = input
            .get("inbox")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let message = input.get("message").cloned().unwrap_or(JsonValue::Null);
        // An owner that already ended cannot receive the message; the run still settles.
        let result = step.engine().resume_hook(&inbox, message).await;
        if let Err(error) = &result {
            tracing::warn!(%inbox, %error, "resume_hook to the owner failed");
        } else {
            tracing::debug!(%inbox, "resume_hook to the owner succeeded");
        }
        Ok(JsonValue::Null)
    })
    .await?;
    Ok(())
}

/// Resumes one hook by token from inside a run, as a journaled step (`resumeHookStep`). A hook
/// that is already gone is not an error: the reply it carried has no reader left.
pub async fn resume_hook_step(
    ctx: &WorkflowCtx,
    token: &str,
    payload: JsonValue,
) -> Result<(), WorkflowError> {
    let input = serde_json::json!({ "token": token, "payload": payload });
    ctx.step("resumeHook", input, |step, input| async move {
        let token = input
            .get("token")
            .and_then(JsonValue::as_str)
            .unwrap_or_default()
            .to_string();
        let payload = input.get("payload").cloned().unwrap_or(JsonValue::Null);
        let _ = step.engine().resume_hook(&token, payload).await;
        Ok(JsonValue::Null)
    })
    .await?;
    Ok(())
}

/// The existing private owner hook retained for already-journaled background body messages.
pub fn background_owner_channel_token(task_inbox_token: &str) -> String {
    format!("{task_inbox_token}:owner")
}

/// The background (session-owned task) owner: `createBackgroundWorkflowOwner` folded with the
/// run loop of `workflow.ts`.
async fn run_background_owner(
    ctx: WorkflowCtx,
    input: WorkflowToolRunInput,
    view: TaskView,
) -> Result<JsonValue, WorkflowError> {
    let commands = ctx.create_hook(HookOptions {
        token: Some(input.hook_token.clone()),
        is_system: true,
        ..Default::default()
    });
    let owner_channel_token = background_owner_channel_token(&input.hook_token);
    let owner_channel = ctx.create_hook(HookOptions {
        token: Some(owner_channel_token.clone()),
        is_system: true,
        ..Default::default()
    });
    let from = create_workflow_body_ref(&input, &ctx.run_id());
    let mut owner = BackgroundOwner {
        ctx: ctx.clone(),
        from: from.clone(),
        parent_session_id: input.session.id.clone(),
        pending_inputs: Vec::new(),
        answer_receipts: Vec::new(),
        update_index: 0,
        consumed_reports: 0,
        view,
    };
    // The claimed owner reports the task's `work.started` to its activity observer.
    if let Err(error) = crate::tasks::child::notify::emit_task_activity(
        &ctx,
        &owner.view,
        input.activity_observer.as_ref(),
    )
    .await
    {
        commands.dispose();
        owner_channel.dispose();
        return Err(error);
    }
    let abort = CancelToken::new();

    // Owner traffic must wait until the parent has acknowledged task dispatch.
    let admitted = loop {
        let payload = match commands.next().await {
            Ok(payload) => payload,
            Err(error) => {
                commands.dispose();
                owner_channel.dispose();
                return Err(error);
            }
        };
        let disposition = match owner.handle_command(&payload, &abort, false).await {
            Ok(disposition) => disposition,
            Err(error) => {
                commands.dispose();
                owner_channel.dispose();
                return Err(error);
            }
        };
        match disposition {
            CommandDisposition::Start => break true,
            CommandDisposition::Stop => break false,
            CommandDisposition::Continue => {}
        }
    };
    if !admitted || abort.is_cancelled() {
        commands.dispose();
        owner_channel.dispose();
        return Ok(JsonValue::Null);
    }

    let mut body_input = input.clone();
    body_input.owner = WorkflowToolRunOwner {
        // Answers and new body decisions share this hook's committed delivery order.
        // Keep reading the existing private hook for messages already in retained journals.
        inbox: input.hook_token.clone(),
    };
    let body = execute_workflow_body(&ctx, &body_input, abort.clone()).fuse();
    let mut body = std::pin::pin!(body);
    let mut body_result: Option<crate::tools::workflow::body::WorkflowBodyResult> = None;
    // The body's outcome settles the task only once every report it persisted has been delivered
    // (`consumedReports >= bodyResult.reportCount`).
    let mut cleanup_deadline = CleanupDeadline::default();
    let result = loop {
        if body_result
            .as_ref()
            .is_some_and(|result| owner.consumed_reports >= result.report_count)
        {
            break body_result.take();
        }
        cleanup_deadline.arm_if_cancelled(&ctx, &abort);
        let mut next_command = commands.next().fuse();
        let mut next_owner = owner_channel.next().fuse();
        let mut deadline = std::pin::pin!(cleanup_deadline.elapsed().fuse());
        let mut body_next = if body_result.is_none() {
            futures::future::Either::Left(&mut body)
        } else {
            futures::future::Either::Right(futures::future::pending().fuse())
        };
        futures::select_biased! {
            outcome = body_next => body_result = Some(outcome),
            () = deadline => break None,
            payload = next_command => {
                if let Ok(payload) = payload {
                    owner.handle_command(&payload, &abort, true).await?;
                }
            }
            payload = next_owner => {
                if let Ok(payload) = payload {
                    match serde_json::from_value::<WorkflowToolRunMessage>(payload) {
                        Ok(message) => owner.handle_message(message).await?,
                        Err(error) => tracing::warn!(
                            run_id = %ctx.run_id(),
                            %error,
                            "dropping an unparseable owner-channel message"
                        ),
                    }
                }
            }
        }
    };
    commands.dispose();
    owner_channel.dispose();

    // Cleanup cannot undo cancellation, even when the body returns success.
    let outcome = match result {
        Some(result) if !abort.is_cancelled() => result.outcome,
        _ => WorkflowToolRunOutcome::Cancelled {
            reason: Some("The workflow tool run was cancelled.".into()),
        },
    };
    let transitioned = owner.apply_transition(TaskTransitionCommand::Outcome(
        WorkflowToolRunOutcomeMessage {
            from,
            result: outcome,
        },
    ));
    if transitioned || owner.view.status() == adam_protocol::TaskStatus::Cancelled {
        owner.notify_view().await?;
    }
    Ok(JsonValue::Null)
}

enum CommandDisposition {
    Start,
    Stop,
    Continue,
}

struct BackgroundOwner {
    ctx: WorkflowCtx,
    from: adam_protocol::WorkflowToolRunRef,
    /// The owning session's id; resolved into a logical `sessionCommandHookToken` on every
    /// notify, exactly as eve's `parentContinuationToken` is derived in `tool-execution.ts`
    /// (`sessionCommandHookToken(this.initialSession.sessionId)`).
    parent_session_id: String,
    /// Source-owned requests from the actual run-private channel, rebuilt by durable replay.
    /// The public TaskView is their aggregate; it never supplies missing native ownership.
    pending_inputs: Vec<OwnedTaskInputBatch>,
    /// Rebuilt from completed delivery steps, never a controller-inbox acknowledgement.
    /// A full collection is not evicted into apparent uniqueness.
    answer_receipts: Vec<adam_protocol::TaskAnswerReceipt>,
    update_index: u64,
    /// Body reports delivered so far (`consumedReports`).
    consumed_reports: u64,
    view: TaskView,
}

#[derive(Clone)]
struct OwnedTaskInputBatch {
    message: WorkflowToolRunRequestMessage,
    outstanding: std::collections::BTreeSet<String>,
}

impl OwnedTaskInputBatch {
    fn same_source(&self, message: &WorkflowToolRunRequestMessage) -> bool {
        self.message.from.run_id == message.from.run_id
            && self.message.from.call_id == message.from.call_id
            && self.message.from.turn_id == message.from.turn_id
            && self.message.reply_to == message.reply_to
            && self.message.request_owner == message.request_owner
            && self.message.input_source == message.input_source
    }

    fn matches_resolution_owner(
        &self,
        event: &adam_protocol::SubagentAuthorizationEventHookPayload,
        resolved: &adam_protocol::InputResolvedData,
    ) -> bool {
        match (
            &self.message.request_owner,
            &self.message.request_coordinates,
        ) {
            (Some(owner), Some(coordinates)) => {
                owner.call_id == event.call_id
                    && owner.child_session_id == event.child_session_id
                    && owner.turn_id == resolved.turn_id
                    && coordinates.sequence == resolved.sequence
                    && coordinates.step_index == resolved.step_index
                    && coordinates.turn_id == resolved.turn_id
            }
            (None, None) if matches!(self.message.request, WorkflowToolRequest::Ask { .. }) => {
                event.call_id == self.message.from.call_id
                    && event.child_session_id == self.message.from.run_id
                    && resolved.turn_id == self.message.from.turn_id
                    && resolved.sequence == self.message.from.sequence
                    && resolved.step_index == self.message.from.step_index
            }
            _ => false,
        }
    }
}

fn task_input_batches(
    pending: &[OwnedTaskInputBatch],
    message: &WorkflowToolRunRequestMessage,
) -> Result<Vec<OwnedTaskInputBatch>, WorkflowError> {
    if message.from.run_id.is_empty() || message.input_source.as_deref().is_some_and(str::is_empty)
    {
        return Err(WorkflowError::failed(
            "The task input source is unavailable.",
        ));
    }
    let requests = workflow_tool_run_input_requests(message)
        .map_err(|error| WorkflowError::failed(error.to_string()))?;
    let outstanding = requests
        .iter()
        .map(|r| r.request_id.clone())
        .collect::<std::collections::BTreeSet<_>>();
    if outstanding.len() != requests.len() || outstanding.contains("") {
        return Err(WorkflowError::failed(
            "The task input batch has conflicting request identities.",
        ));
    }
    let mut next = pending
        .iter()
        .filter(|batch| !batch.same_source(message))
        .cloned()
        .collect::<Vec<_>>();
    if next
        .iter()
        .any(|batch| !batch.outstanding.is_disjoint(&outstanding))
    {
        return Err(WorkflowError::failed(
            "Another task input source already owns this request.",
        ));
    }
    if !outstanding.is_empty() {
        next.push(OwnedTaskInputBatch {
            message: message.clone(),
            outstanding,
        });
    }
    Ok(next)
}

fn task_input_projection(
    pending: &[OwnedTaskInputBatch],
) -> Result<Vec<adam_protocol::TaskInputRequest>, WorkflowError> {
    let mut requests = Vec::new();
    for batch in pending {
        requests.extend(
            workflow_tool_run_input_requests(&batch.message)
                .map_err(|error| WorkflowError::failed(error.to_string()))?
                .iter()
                .filter(|request| batch.outstanding.contains(&request.request_id))
                .map(to_task_input_request),
        );
    }
    Ok(requests)
}

impl BackgroundOwner {
    fn apply_transition(&mut self, command: TaskTransitionCommand) -> bool {
        match apply_task_transition(self.view.clone(), command) {
            TaskTransitionResult::Accepted { view } => {
                let live = match &view.state {
                    adam_protocol::TaskViewState::InputRequired { input_requests } => {
                        input_requests
                            .iter()
                            .filter_map(adam_protocol::read_task_input_request_id)
                            .map(str::to_owned)
                            .collect::<std::collections::BTreeSet<_>>()
                    }
                    _ => std::collections::BTreeSet::new(),
                };
                for batch in &mut self.pending_inputs {
                    batch.outstanding.retain(|id| live.contains(id));
                }
                self.pending_inputs
                    .retain(|batch| !batch.outstanding.is_empty());
                self.view = view;
                true
            }
            TaskTransitionResult::Noop { .. } | TaskTransitionResult::Rejected { .. } => false,
        }
    }

    /// One task inbox payload: an admitted body message, control cancel, command, or answer.
    /// `admitted` is whether the parent already acknowledged dispatch: a later duplicate `ready`
    /// or `reject-dispatch` is ignored.
    async fn handle_command(
        &mut self,
        payload: &JsonValue,
        abort: &CancelToken,
        admitted: bool,
    ) -> Result<CommandDisposition, WorkflowError> {
        if admitted
            && let Ok(message) = serde_json::from_value::<WorkflowToolRunMessage>(payload.clone())
        {
            self.handle_message(message).await?;
            return Ok(CommandDisposition::Continue);
        }
        if is_workflow_tool_run_control_message(payload)
            && payload.get("kind").and_then(JsonValue::as_str) == Some("cancel")
        {
            self.apply_transition(TaskTransitionCommand::Command(TaskCommand::Cancel {
                usage: None,
            }));
            abort.cancel();
            if !admitted && self.view.status().is_terminal() {
                self.notify_view().await?;
            }
            return Ok(CommandDisposition::Stop);
        }
        let Ok(payload) = serde_json::from_value::<TaskRunInboundPayload>(payload.clone()) else {
            return Ok(CommandDisposition::Continue);
        };
        Ok(match payload {
            TaskRunInboundPayload::Command(command) => match command.command {
                TaskCommand::Ready | TaskCommand::RejectDispatch { .. } if admitted => {
                    CommandDisposition::Continue
                }
                TaskCommand::Ready => {
                    if self.view.status().is_terminal() {
                        // Work cancelled before admission settles now, once the parent can
                        // record it.
                        self.notify_view().await?;
                        CommandDisposition::Stop
                    } else {
                        CommandDisposition::Start
                    }
                }
                TaskCommand::RejectDispatch { .. } => {
                    self.apply_transition(TaskTransitionCommand::Command(command.command));
                    CommandDisposition::Stop
                }
                // A pre-admission cancel waits for the parent's `ready` (or `reject-dispatch`)
                // before the run ends, like any other command.
                TaskCommand::Cancel { .. } => {
                    if self.apply_transition(TaskTransitionCommand::Command(command.command)) {
                        abort.cancel();
                    }
                    CommandDisposition::Continue
                }
                other => {
                    self.apply_transition(TaskTransitionCommand::Command(other));
                    CommandDisposition::Continue
                }
            },
            // An answer the parent routed through this task: forward it to the blocked child and
            // clear `input_required` as one durable decision (`resolveAnsweredCommand`).
            TaskRunInboundPayload::Answer(answer) => {
                if let Some(command) = self.resolve_answered_command(&answer).await? {
                    self.apply_transition(TaskTransitionCommand::Command(command));
                }
                CommandDisposition::Continue
            }
        })
    }

    /// `resolveAnsweredCommand`: the outstanding requests `answer` covers, forwarded through
    /// `deliverTaskInputResponsesStep`; `None` when nothing was outstanding or the child is gone.
    async fn resolve_answered_command(
        &mut self,
        answer: &adam_protocol::TaskInboundAnswerInput,
    ) -> Result<Option<TaskCommand>, WorkflowError> {
        let adam_protocol::TaskViewState::InputRequired { input_requests } = &self.view.state
        else {
            return Ok(None);
        };
        if answer.task_id != self.view.task_id {
            return Ok(None);
        }
        let outstanding: std::collections::HashSet<&str> = input_requests
            .iter()
            .filter_map(adam_protocol::read_task_input_request_id)
            .collect();
        let Some(batch) = self
            .pending_inputs
            .iter()
            .find(|batch| {
                batch.message.reply_to == answer.child_continuation_token
                    && answer
                        .input_responses
                        .iter()
                        .any(|r| batch.outstanding.contains(&r.request_id))
            })
            .cloned()
        else {
            return Ok(None);
        };
        if answer.input_responses.iter().any(|response| {
            outstanding.contains(response.request_id.as_str())
                && !batch.outstanding.contains(&response.request_id)
        }) {
            return Ok(None);
        }
        let request_ids = answer
            .input_responses
            .iter()
            .filter(|response| {
                batch.outstanding.contains(&response.request_id)
                    && outstanding.contains(response.request_id.as_str())
            })
            .map(|response| response.request_id.clone())
            .collect::<Vec<_>>();
        if request_ids.is_empty() {
            return Ok(None);
        }
        let answer_hook_run_id = batch
            .message
            .request_coordinates
            .is_none()
            .then(|| batch.message.from.run_id.clone());
        let input = serde_json::json!({
            "answer": answer,
            "parentSessionId": self.parent_session_id,
            "answerHookRunId": answer_hook_run_id,
            "requestIds": request_ids,
        });
        let delivered = self
            .ctx
            .step(
                "deliverTaskInputResponses",
                input,
                |step, input| async move {
                    let answer: adam_protocol::TaskInboundAnswerInput = serde_json::from_value(
                        input.get("answer").cloned().unwrap_or(JsonValue::Null),
                    )
                    .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                    let answer_hook_run_id = input
                        .get("answerHookRunId")
                        .and_then(JsonValue::as_str)
                        .map(str::to_string);
                    let request_ids: Vec<String> = serde_json::from_value(
                        input.get("requestIds").cloned().unwrap_or(JsonValue::Null),
                    )
                    .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                    let remote = crate::tasks::child::notify::remote_task_input_delivery();
                    let parent_session_id = input
                        .get("parentSessionId")
                        .and_then(JsonValue::as_str)
                        .ok_or_else(|| {
                            adam_workflow::StepError::fatal("Missing native task parent session.")
                        })?;
                    let outcome = crate::tasks::child::notify::deliver_task_input_responses_step(
                        step.engine(),
                        parent_session_id,
                        remote.as_deref(),
                        &answer,
                        answer_hook_run_id.as_deref(),
                        &request_ids,
                    )
                    .await
                    .map_err(|error| adam_workflow::StepError::failed(error.to_string()))?;
                    serde_json::to_value(outcome)
                        .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))
                },
            )
            .await?;
        // Historical successful step results are already accepted work, without receipt
        // evidence. Reading that result must never repeat the delivery to manufacture credit.
        let outcome = match delivered {
            JsonValue::Bool(true) => {
                crate::tasks::child::DeliverTaskInputOutcome::Delivered { receipt: None }
            }
            JsonValue::Bool(false) => crate::tasks::child::DeliverTaskInputOutcome::Unreachable,
            value => serde_json::from_value(value)
                .map_err(|error| WorkflowError::failed(error.to_string()))?,
        };
        if let crate::tasks::child::DeliverTaskInputOutcome::Delivered {
            receipt: Some(receipt),
        } = &outcome
            && let Some(forwarding_id) = answer
                .forwarding_id
                .as_ref()
                .filter(|id| adam_protocol::is_receipt_identifier(id))
            && receipt.is_valid()
        {
            let report = adam_protocol::TaskAnswerReceipt {
                forwarding_id: forwarding_id.clone(),
                receipt: receipt.clone(),
            };
            if self.answer_receipts.len() < 64 && !self.answer_receipts.contains(&report) {
                self.answer_receipts.push(report);
            }
        }
        // A task's own one-shot ask has now acknowledged its native hook delivery. Publish
        // that decision from this owner before its body can finish and retire the task.
        if outcome.is_delivered()
            && answer_hook_run_id.is_some()
            && matches!(&batch.message.request, WorkflowToolRequest::Ask { .. })
        {
            let resolutions = answer
                .input_responses
                .iter()
                .filter(|response| request_ids.contains(&response.request_id))
                .map(|response| adam_protocol::InputResolution {
                    request_id: response.request_id.clone(),
                    kind: adam_protocol::InputRequestKind::Question,
                    outcome: adam_protocol::InputResolutionOutcome::Answered,
                    response: Some(response.clone()),
                })
                .collect();
            let from = &batch.message.from;
            let event = adam_protocol::SubagentAuthorizationEventHookPayload {
                input_source: None,
                call_id: from.call_id.clone(),
                child_session_id: from.run_id.clone(),
                kind: Default::default(),
                subagent_name: from.tool_name.clone(),
                event: adam_protocol::SubagentAuthorizationEvent::InputResolved(
                    adam_protocol::InputResolvedData {
                        sequence: from.sequence,
                        step_index: from.step_index,
                        turn_id: from.turn_id.clone(),
                        resolutions,
                    },
                ),
            };
            let event =
                super::owner_inbox::workflow_tool_run_authorization_payload(&batch.message, &event);
            self.ctx
                .step(
                    "recordNativeTaskQuestionResolution",
                    serde_json::json!({"taskId":self.view.task_id,"event":event}),
                    |_step, input| async move { Ok(input) },
                )
                .await?;
            self.notify_parent(TaskParentNotification::Authorization {
                task_id: self.view.task_id.clone(),
                hook_payload: event,
                answer_receipts: Vec::new(),
            })
            .await?;
        }
        // A child may reject this responder after accepting the delivery. Keep its approval
        // outstanding until approval.settled, while ordinary questions and the workflow's own
        // one-shot answer hooks finish as soon as they are delivered.
        let completed_ids = input_requests
            .iter()
            .filter(|request| {
                answer_hook_run_id.is_some()
                    || request.get("kind").and_then(JsonValue::as_str) != Some("tool-approval")
            })
            .filter_map(adam_protocol::read_task_input_request_id)
            .filter(|id| request_ids.iter().any(|request_id| request_id == id))
            .map(str::to_string)
            .collect();
        Ok(outcome.is_delivered().then_some(TaskCommand::Answered {
            request_ids: completed_ids,
        }))
    }

    /// One message the body sent its owner (`handleMessage`).
    async fn handle_message(
        &mut self,
        message: WorkflowToolRunMessage,
    ) -> Result<(), WorkflowError> {
        let from = match &message {
            WorkflowToolRunMessage::Report(message) => &message.from,
            WorkflowToolRunMessage::Request(message) => &message.from,
            WorkflowToolRunMessage::Outcome(message) => &message.from,
        };
        if from != &self.from {
            tracing::warn!(run_id = %self.ctx.run_id(), "dropping a foreign workflow owner message");
            return Ok(());
        }
        match message {
            WorkflowToolRunMessage::Report(report) => self.handle_report(report).await,
            WorkflowToolRunMessage::Outcome(_) => {
                // The body's own outcome is the run's result; nested outcomes are not a thing on
                // the owner channel.
                Ok(())
            }
            WorkflowToolRunMessage::Request(request) => self.handle_request(request).await,
        }
    }

    async fn handle_report(&mut self, report: WorkflowToolRunReport) -> Result<(), WorkflowError> {
        self.consumed_reports += 1;
        let index = self.update_index;
        self.update_index += 1;
        if self.view.metadata.kind != "subagent" || self.view.status().is_terminal() {
            return Ok(());
        }
        self.notify_parent(TaskParentNotification::View {
            view: self.view.clone(),
            update: Some((report, index)),
        })
        .await
    }

    async fn handle_request(
        &mut self,
        message: WorkflowToolRunRequestMessage,
    ) -> Result<(), WorkflowError> {
        let task_id = self.view.task_id.clone();
        match &message.request {
            WorkflowToolRequest::Agent(_) => {
                if self.view.status().is_terminal() {
                    return Ok(());
                }
                self.notify_parent(TaskParentNotification::Request {
                    task_id,
                    request: message,
                })
                .await
            }
            WorkflowToolRequest::Interaction { .. } => {
                if self.view.status().is_terminal() {
                    return Ok(());
                }
                self.notify_parent(TaskParentNotification::Request {
                    task_id,
                    request: message,
                })
                .await
            }
            WorkflowToolRequest::Authorization { event } => {
                if event.child_session_id == message.from.run_id
                    && let adam_protocol::SubagentAuthorizationEvent::InputResolved(resolved) =
                        &event.event
                    && (event.call_id != message.from.call_id
                        || event.input_source != message.input_source
                        || resolved.turn_id != message.from.turn_id
                        || resolved.sequence != message.from.sequence
                        || resolved.step_index != message.from.step_index
                        || resolved.resolutions.len() != 1
                        || resolved.resolutions.iter().any(|resolution| {
                            resolution.request_id != message.reply_to
                                || resolution.kind != adam_protocol::InputRequestKind::Question
                                || resolution.outcome
                                    != adam_protocol::InputResolutionOutcome::Ignored
                                || resolution.response.is_some()
                        }))
                {
                    return Ok(());
                }
                if let adam_protocol::SubagentAuthorizationEvent::ApprovalSettled(settled) =
                    &event.event
                    && self.pending_inputs.iter().any(|batch| {
                        batch.outstanding.contains(&settled.request_id)
                            && batch.message.request_owner.as_ref().is_some_and(|owner| {
                                owner.call_id == event.call_id
                                    && owner.child_session_id == event.child_session_id
                                    && owner.turn_id == settled.turn_id
                            })
                    })
                    && matches!(&self.view.state,
                    adam_protocol::TaskViewState::InputRequired { input_requests }
                        if input_requests.iter().any(|request| {
                            request.get("kind").and_then(JsonValue::as_str) == Some("tool-approval")
                                && adam_protocol::read_task_input_request_id(request)
                                    == Some(settled.request_id.as_str())
                        }))
                {
                    self.apply_transition(TaskTransitionCommand::Command(TaskCommand::Answered {
                        request_ids: vec![settled.request_id.clone()],
                    }));
                }
                if let adam_protocol::SubagentAuthorizationEvent::InputResolved(resolved) =
                    &event.event
                {
                    let request_ids = resolved.resolutions.iter().filter(|resolution| {
                        self.pending_inputs.iter().any(|batch| {
                            batch.outstanding.contains(&resolution.request_id)
                                && batch.matches_resolution_owner(event, resolved)
                                && event.input_source == batch.message.input_source
                                && workflow_tool_run_input_requests(&batch.message).is_ok_and(|requests| requests.iter().any(|request| {
                                    request.request_id == resolution.request_id && request.kind == resolution.kind
                                        && (request.kind != adam_protocol::InputRequestKind::ToolApproval || resolution.outcome == adam_protocol::InputResolutionOutcome::Ignored)
                                }))
                        })
                    }).map(|resolution| resolution.request_id.clone()).collect::<Vec<_>>();
                    if event.child_session_id == message.from.run_id && !request_ids.is_empty() {
                        let event = super::owner_inbox::workflow_tool_run_authorization_payload(
                            &message, event,
                        );
                        self.ctx
                            .step(
                                "recordNativeTaskQuestionResolution",
                                serde_json::json!({"taskId":task_id,"event":event}),
                                |_step, input| async move { Ok(input) },
                            )
                            .await?;
                    }
                    self.apply_transition(TaskTransitionCommand::Command(TaskCommand::Answered {
                        request_ids,
                    }));
                }
                let event_value = serde_json::to_value(&event.event).unwrap_or(JsonValue::Null);
                let event_type = event_value
                    .get("type")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default();
                // `deliverWorkflowAuthorization`: the run's own sign-in events are forwarded, then
                // acknowledged; a child agent's events reuse the invocation reply channel, which
                // is not an event acknowledgement.
                let own_event = event.child_session_id == message.from.run_id;
                // A cancelled workflow may still need to close its own displayed prompt.
                let closes_prompt =
                    own_event && matches!(event_type, "authorization.completed" | "input.resolved");
                let reply_to = message.reply_to.clone();
                if !self.view.status().is_terminal() || closes_prompt {
                    if own_event
                        && matches!(
                            event.event,
                            adam_protocol::SubagentAuthorizationEvent::AuthorizationRequired(_)
                                | adam_protocol::SubagentAuthorizationEvent::AuthorizationCompleted(
                                    _
                                )
                        )
                    {
                        let native = super::owner_inbox::workflow_tool_run_authorization_payload(
                            &message, event,
                        );
                        self.ctx
                            .step(
                                "recordNativeTaskAuthorizationEvent",
                                serde_json::json!({"taskId":task_id,"event":native}),
                                |_step, input| async move { Ok(input) },
                            )
                            .await?;
                    }
                    let answer_receipts = self
                        .answer_receipts
                        .iter()
                        .filter(|report| report.receipt.belongs_to(&event.child_session_id))
                        .cloned()
                        .collect();
                    self.notify_parent(TaskParentNotification::Authorization {
                        task_id,
                        hook_payload: super::owner_inbox::workflow_tool_run_authorization_payload(
                            &message, event,
                        ),
                        answer_receipts,
                    })
                    .await?;
                }
                if own_event {
                    resume_hook_step(&self.ctx, &reply_to, JsonValue::Null).await?;
                }
                Ok(())
            }
            WorkflowToolRequest::Ask { .. }
            | WorkflowToolRequest::Input(_)
            | WorkflowToolRequest::InputBatch { .. } => {
                if self.view.status().is_terminal() {
                    return Ok(());
                }
                let pending = task_input_batches(&self.pending_inputs, &message)?;
                let input_requests = task_input_projection(&pending)?;
                let command = if input_requests.is_empty() {
                    let request_ids = self
                        .pending_inputs
                        .iter()
                        .flat_map(|batch| batch.outstanding.iter().cloned())
                        .collect();
                    TaskCommand::Answered { request_ids }
                } else {
                    TaskCommand::RequireInput { input_requests }
                };
                if !self.apply_transition(TaskTransitionCommand::Command(command)) {
                    return Ok(());
                }
                self.pending_inputs = pending;
                if matches!(&message.request, WorkflowToolRequest::Ask { .. }) {
                    for request in workflow_tool_run_input_requests(&message)
                        .map_err(|e| WorkflowError::failed(e.to_string()))?
                    {
                        self.ctx
                            .step(
                                "recordNativeTaskQuestionOpened",
                                serde_json::json!({"taskId":task_id,"request":request}),
                                |_step, input| async move { Ok(input) },
                            )
                            .await?;
                    }
                }
                self.notify_parent(TaskParentNotification::Request {
                    task_id,
                    request: message,
                })
                .await
            }
        }
    }

    /// Delivers the task's current view (`notifyTaskParent({ view })`); a terminal view rides in
    /// the task envelope so the parent records it.
    async fn notify_view(&self) -> Result<(), WorkflowError> {
        if self.view.status().is_terminal() {
            let summary = crate::session::delivery_publication::task_publication::terminal_summary(
                &self.view,
            )
            .map_err(|e| WorkflowError::failed(e.to_string()))?;
            // This plain native output is distinct from authored step result envelopes.
            self.ctx
                .step(
                    "recordNativeTaskTerminal",
                    summary,
                    |_step, input| async move { Ok(input) },
                )
                .await?;
        }
        self.notify_parent(TaskParentNotification::View {
            view: self.view.clone(),
            update: None,
        })
        .await
    }

    /// `notifyTaskParent`, folded with `execution/tasks/child/notify.ts`'s command construction
    /// (`notify_task_parent`): the resume itself is journaled as a step so a replay does not
    /// re-deliver it, matching eve's `"use step"` pragma on `notifyTaskParent`. The parent is
    /// addressed by `sessionCommandHookToken(parentSessionId)`, exactly as eve's
    /// `tool-execution.ts` derives `parentContinuationToken`.
    async fn notify_parent(
        &self,
        notification: TaskParentNotification,
    ) -> Result<(), WorkflowError> {
        let token = session_command_hook_token(&self.parent_session_id);
        let notification = serde_json::to_value(&notification)
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        let payload = serde_json::json!({ "token": token, "notification": notification });
        self.ctx
            .step("notifyTaskParent", payload, |step, input| async move {
                let token = input
                    .get("token")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                let notification: TaskParentNotification = input
                    .get("notification")
                    .cloned()
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|error: serde_json::Error| {
                        adam_workflow::StepError::fatal(error.to_string())
                    })?
                    .ok_or_else(|| {
                        adam_workflow::StepError::fatal(
                            "notifyTaskParent step is missing its notification payload".to_string(),
                        )
                    })?;
                notify_task_parent(step.engine(), &token, notification)
                    .await
                    .map_err(|error| adam_workflow::StepError::failed(error.to_string()))?;
                Ok(JsonValue::Null)
            })
            .await?;
        Ok(())
    }
}

fn to_task_input_request(request: &adam_protocol::InputRequest) -> adam_protocol::TaskInputRequest {
    serde_json::to_value(request).unwrap_or(JsonValue::Null)
}

#[cfg(test)]
mod independent_input_sources {
    use super::*;
    use serde_json::json;

    fn input(source: Option<&str>, id: &str) -> WorkflowToolRunRequestMessage {
        serde_json::from_value(json!({
            "inputSource":source,
            "from":{"callId":"task-call","execution":"background","input":{},"runId":"native-task-run","sequence":0,"stepIndex":0,"toolName":"workflow","turnId":"parent-turn","taskId":"task"},
            "replyTo":"shared-child",
            "requestOwner":{"callId":"child-call","childSessionId":"child","turnId":"child-turn"},
            "requestCoordinates":{"sequence":3,"stepIndex":2,"turnId":"child-turn"},
            "request":{"kind":"input-batch","requests":[{"requestId":id,"kind":"question","prompt":"Continue?","action":{"kind":"tool-call","callId":"ask","toolName":"ask","input":{}}}]}
        })).unwrap()
    }

    #[test]
    fn replays_actual_single_source_owner_and_composes_independent_pending_batches() {
        // A historical message has no source marker but retains its real native child owner.
        let old = input(None, "old");
        let replayed = task_input_batches(
            &[],
            &serde_json::from_value(serde_json::to_value(&old).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(replayed[0].message.request_owner, old.request_owner);
        assert_eq!(replayed[0].message.input_source, None);
        let message = input(Some("alice"), "a");
        let resolution: adam_protocol::SubagentAuthorizationEventHookPayload = serde_json::from_value(json!({
            "kind":"subagent-authorization-event","subagentName":"worker","callId":"child-call","childSessionId":"child","inputSource":"alice",
            "event":{"type":"input.resolved","data":{"sequence":3,"stepIndex":2,"turnId":"child-turn","resolutions":[{"requestId":"a","kind":"question","outcome":"ignored"}]}}
        })).unwrap();
        let forwarded = super::super::owner_inbox::workflow_tool_run_authorization_payload(
            &message,
            &resolution,
        );
        assert_eq!(
            forwarded.input_source,
            Some(super::super::owner_inbox::workflow_tool_run_input_source(
                &message
            ))
        );
        assert_eq!(forwarded.event, resolution.event);
        assert_eq!(forwarded.child_session_id, resolution.child_session_id);
        assert_eq!(forwarded.call_id, resolution.call_id);
        let alice = task_input_batches(&[], &input(Some("alice"), "a")).unwrap();
        let both = task_input_batches(&alice, &input(Some("bob"), "b")).unwrap();
        assert_eq!(task_input_projection(&both).unwrap().len(), 2);
        let mut replacement = input(Some("alice"), "a2");
        let next = task_input_batches(&both, &replacement).unwrap();
        let ids = task_input_projection(&next)
            .unwrap()
            .iter()
            .filter_map(adam_protocol::read_task_input_request_id)
            .map(str::to_owned)
            .collect::<Vec<_>>();
        assert_eq!(ids, vec!["b", "a2"]);
        assert!(task_input_batches(&next, &input(Some("alice"), "b")).is_err());
        replacement.request_owner.as_mut().unwrap().child_session_id = "foreign".into();
        assert!(task_input_batches(&next, &replacement).is_err());
        let mut partly_answered = both;
        partly_answered[0].outstanding.remove("a");
        assert_eq!(
            task_input_projection(&partly_answered).unwrap()[0]["requestId"],
            "b"
        );
        assert_eq!(
            partly_answered[1].message.request_owner,
            input(Some("bob"), "b").request_owner
        );
    }
}
