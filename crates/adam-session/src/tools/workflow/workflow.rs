//! The workflow-tool-run workflow (`execution/tools/workflow/workflow.ts`).
//!
//! One run owns admission, command intake, body execution and settlement for one authored
//! workflow-tool call. It claims its own hook so the owner can cancel it, executes the registered
//! body, and resumes the owner's inbox with the outcome.
//!
//! A *background* run (`workflow-owner-background.ts`) is the session-owned task form: its hook
//! is the task inbox, it waits for the parent's `ready` command before running the body, the
//! body's owner messages land on a run-private owner channel, and everything the parent must see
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
                        if !abort.is_cancelled() {
                            cancel_reason = payload
                                .get("reason")
                                .and_then(JsonValue::as_str)
                                .map(str::to_string);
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

    // Cleanup cannot undo cancellation, even when the body returns success.
    let outcome = match result {
        Some(result) if !abort.is_cancelled() => result.outcome,
        _ => WorkflowToolRunOutcome::Cancelled {
            reason: Some(
                cancel_reason.unwrap_or_else(|| "The workflow tool run was cancelled.".into()),
            ),
        },
    };
    let from = create_workflow_body_ref(&input, &ctx.run_id());
    // `createBlockingWorkflow().handleMessage`: the terminal outcome must reach the waiting turn;
    // only a cancelled outcome may find its owner already gone.
    let if_present = matches!(outcome, WorkflowToolRunOutcome::Cancelled { .. });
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

/// The owner-channel hook token a background run's body reaches its owner through.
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
        parent_session_id: input.session.id.clone(),
        answer_hooks: std::collections::HashMap::new(),
        input_request_owner: None,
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
        inbox: owner_channel_token,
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
    /// The owning session's id; resolved into a logical `sessionCommandHookToken` on every
    /// notify, exactly as eve's `parentContinuationToken` is derived in `tool-execution.ts`
    /// (`sessionCommandHookToken(this.initialSession.sessionId)`).
    parent_session_id: String,
    /// Reply hooks of the body's own `ask()` requests, by reply token (`answerHooks`): an
    /// answer to one resumes that hook directly instead of a child session.
    answer_hooks: std::collections::HashMap<String, String>,
    /// Runtime-owned source of the current child input batch, rebuilt by durable replay.
    input_request_owner: Option<adam_protocol::SubagentInputRequestOwner>,
    /// Rebuilt from completed delivery steps, never a controller-inbox acknowledgement.
    /// A full collection is not evicted into apparent uniqueness.
    answer_receipts: Vec<adam_protocol::TaskAnswerReceipt>,
    update_index: u64,
    /// Body reports delivered so far (`consumedReports`).
    consumed_reports: u64,
    view: TaskView,
}

impl BackgroundOwner {
    fn apply_transition(&mut self, command: TaskTransitionCommand) -> bool {
        match apply_task_transition(self.view.clone(), command) {
            TaskTransitionResult::Accepted { view } => {
                self.view = view;
                true
            }
            TaskTransitionResult::Noop { .. } | TaskTransitionResult::Rejected { .. } => false,
        }
    }

    /// One task inbox payload: the owner's control cancel, a task command, or an answer.
    /// `admitted` is whether the parent already acknowledged dispatch: a later duplicate `ready`
    /// or `reject-dispatch` is ignored.
    async fn handle_command(
        &mut self,
        payload: &JsonValue,
        abort: &CancelToken,
        admitted: bool,
    ) -> Result<CommandDisposition, WorkflowError> {
        if is_workflow_tool_run_control_message(payload) {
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
        let request_ids: Vec<String> = answer
            .input_responses
            .iter()
            .map(|response| response.request_id.clone())
            .filter(|id| outstanding.contains(id.as_str()))
            .collect();
        if request_ids.is_empty() {
            return Ok(None);
        }
        let answer_hook_run_id = self
            .answer_hooks
            .get(&answer.child_continuation_token)
            .cloned();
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
                if let adam_protocol::SubagentAuthorizationEvent::ApprovalSettled(settled) =
                    &event.event
                    && self.input_request_owner.as_ref().is_some_and(|owner| {
                        owner.call_id == event.call_id
                            && owner.child_session_id == event.child_session_id
                            && owner.turn_id == settled.turn_id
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
                let closes_prompt = own_event && event_type == "authorization.completed";
                let reply_to = message.reply_to.clone();
                if !self.view.status().is_terminal() || closes_prompt {
                    let answer_receipts = self
                        .answer_receipts
                        .iter()
                        .filter(|report| report.receipt.belongs_to(&event.child_session_id))
                        .cloned()
                        .collect();
                    self.notify_parent(TaskParentNotification::Authorization {
                        task_id,
                        hook_payload: event.clone(),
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
                if message.request_coordinates.is_none() {
                    self.answer_hooks
                        .insert(message.reply_to.clone(), message.from.run_id.clone());
                }
                let requests = workflow_tool_run_input_requests(&message)
                    .map_err(|error| WorkflowError::failed(error.to_string()))?;
                let accepted = self.apply_transition(TaskTransitionCommand::Command(
                    TaskCommand::RequireInput {
                        input_requests: requests.iter().map(to_task_input_request).collect(),
                    },
                ));
                if !accepted {
                    return Ok(());
                }
                self.input_request_owner = message.request_owner.clone();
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
