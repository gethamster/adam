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
use adam_protocol::{
    DeliverPayload, DeliverTaskEnvelope, JsonValue, TaskAgentRequestDelivery,
    TaskAuthorizationEventDelivery, TaskCommand, TaskInputRequestDelivery, TaskRunInboundPayload,
    TaskView, WorkflowToolAgentRequest, WorkflowToolExecution, WorkflowToolRequest,
    WorkflowToolRunMessage, WorkflowToolRunOutcome, WorkflowToolRunOutcomeMessage,
    WorkflowToolRunOwner, WorkflowToolRunReport, WorkflowToolRunRequestMessage,
    is_workflow_tool_run_control_message, task_authorization_request_id,
};
use adam_tasks::notification::{format_task_notification, format_task_output};
use adam_tasks::transitions::{TaskTransitionCommand, TaskTransitionResult, apply_task_transition};
use adam_workflow::{HookOptions, WorkflowCtx, WorkflowError};
use futures::FutureExt;

use crate::tools::workflow::body::{create_workflow_body_ref, execute_workflow_body};
use crate::tools::workflow::owner_inbox::workflow_tool_run_input_requests;
use crate::tools::workflow::types::WorkflowToolRunInput;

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
    let result = loop {
        let mut next = control.next().fuse();
        futures::select_biased! {
            outcome = body => break outcome,
            payload = next => {
                match payload {
                    Ok(payload) if is_workflow_tool_run_control_message(&payload) => {
                        abort.cancel();
                    }
                    Ok(_) => {}
                    Err(_) => {
                        // The hook was disposed or taken: the body still owns the outcome.
                    }
                }
            }
        }
    };
    control.dispose();

    let outcome = if abort.is_cancelled() {
        WorkflowToolRunOutcome::Cancelled {
            reason: Some("The workflow tool run was cancelled.".into()),
        }
    } else {
        result.outcome
    };
    let from = create_workflow_body_ref(&input, &ctx.run_id());
    send_owner_message(
        &ctx,
        &input.owner.inbox,
        serde_json::json!({ "kind": "outcome", "from": from, "result": outcome }),
    )
    .await?;
    Ok(JsonValue::Null)
}

/// Resumes the owning session's inbox with one message from this run.
pub async fn send_owner_message(
    ctx: &WorkflowCtx,
    owner_inbox: &str,
    message: JsonValue,
) -> Result<(), WorkflowError> {
    let payload = serde_json::json!({ "inbox": owner_inbox, "message": message });
    ctx.step("resumeOwnerHook", payload, |step, input| async move {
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
        parent_inbox: input.owner.inbox.clone(),
        run_id: ctx.run_id(),
        update_index: 0,
        view,
    };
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
        match owner.handle_command(&payload, &abort) {
            CommandDisposition::Start => break true,
            CommandDisposition::Stop => break false,
            CommandDisposition::Continue => {}
        }
    };
    if !admitted || abort.is_cancelled() {
        if owner.view.status().is_terminal() {
            owner.notify_view().await?;
        }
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
    let result = loop {
        let mut next_command = commands.next().fuse();
        let mut next_owner = owner_channel.next().fuse();
        futures::select_biased! {
            outcome = body => break outcome,
            payload = next_command => {
                if let Ok(payload) = payload {
                    owner.handle_command(&payload, &abort);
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

    let outcome = if abort.is_cancelled() {
        WorkflowToolRunOutcome::Cancelled {
            reason: Some("The workflow tool run was cancelled.".into()),
        }
    } else {
        result.outcome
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
    parent_inbox: String,
    run_id: String,
    update_index: u64,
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
    fn handle_command(&mut self, payload: &JsonValue, abort: &CancelToken) -> CommandDisposition {
        if is_workflow_tool_run_control_message(payload) {
            self.apply_transition(TaskTransitionCommand::Command(TaskCommand::Cancel {
                usage: None,
            }));
            abort.cancel();
            return CommandDisposition::Stop;
        }
        let Ok(payload) = serde_json::from_value::<TaskRunInboundPayload>(payload.clone()) else {
            return CommandDisposition::Continue;
        };
        match payload {
            TaskRunInboundPayload::Command(command) => match command.command {
                TaskCommand::Ready => {
                    if self.view.status().is_terminal() {
                        CommandDisposition::Stop
                    } else {
                        CommandDisposition::Start
                    }
                }
                TaskCommand::RejectDispatch { .. } => {
                    self.apply_transition(TaskTransitionCommand::Command(command.command));
                    CommandDisposition::Stop
                }
                TaskCommand::Cancel { .. } => {
                    if self.apply_transition(TaskTransitionCommand::Command(command.command)) {
                        abort.cancel();
                    }
                    CommandDisposition::Stop
                }
                other => {
                    self.apply_transition(TaskTransitionCommand::Command(other));
                    CommandDisposition::Continue
                }
            },
            // Answers are routed by the parent straight to the run's reply hook (the parent's
            // proxy routes record the child's continuation token); nothing to do here.
            TaskRunInboundPayload::Answer(_) => CommandDisposition::Continue,
        }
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
        let index = self.update_index;
        self.update_index += 1;
        if self.view.metadata.kind != "subagent" || self.view.status().is_terminal() {
            return Ok(());
        }
        let task_id = self.view.task_id.clone();
        let message = format!(
            "Background task {task_id} ({}) update: {}",
            self.view.metadata.name,
            format_task_output(&report.update)
        );
        self.notify(
            DeliverPayload {
                message: Some(adam_protocol::UserContent::text(message)),
                ..Default::default()
            },
            format!("{task_id}:update:{task_id}:{index}:{}", report.from.call_id),
        )
        .await
    }

    async fn handle_request(
        &mut self,
        message: WorkflowToolRunRequestMessage,
    ) -> Result<(), WorkflowError> {
        let task_id = self.view.task_id.clone();
        match &message.request {
            WorkflowToolRequest::Agent(agent) => {
                if self.view.status().is_terminal() {
                    return Ok(());
                }
                let invocation_id = match agent {
                    WorkflowToolAgentRequest::AgentInvoke { invocation_id, .. } => {
                        invocation_id.clone()
                    }
                    WorkflowToolAgentRequest::AgentSettled { result } => {
                        format!("{}:settled", result.call_id)
                    }
                };
                let delivery = TaskAgentRequestDelivery {
                    reply_to: message.reply_to.clone(),
                    request: agent.clone(),
                    task_id: task_id.clone(),
                };
                self.notify(
                    DeliverPayload {
                        task: Some(DeliverTaskEnvelope {
                            agent_requests: Some(vec![delivery]),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    format!("{task_id}:agent:{}:{invocation_id}", self.run_id),
                )
                .await
            }
            WorkflowToolRequest::Authorization { event } => {
                let event_value = serde_json::to_value(&event.event).unwrap_or(JsonValue::Null);
                let event_type = event_value
                    .get("type")
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string();
                // A cancelled workflow may still need to close its own displayed prompt.
                let closes_prompt = event.child_session_id == message.from.run_id
                    && event_type == "authorization.completed";
                if self.view.status().is_terminal() && !closes_prompt {
                    return Ok(());
                }
                let data = event_value.get("data").cloned().unwrap_or(JsonValue::Null);
                let coordinate = |key: &str| {
                    data.get(key)
                        .map(|value| match value {
                            JsonValue::String(text) => text.clone(),
                            other => other.to_string(),
                        })
                        .unwrap_or_default()
                };
                let delivery_id = format!(
                    "{task_id}:authorization:{event_type}:{}:{}:{}:{}",
                    coordinate("turnId"),
                    coordinate("stepIndex"),
                    coordinate("sequence"),
                    task_authorization_request_id(&event.event)
                );
                self.notify(
                    DeliverPayload {
                        message: (event_type == "authorization.required").then(|| {
                            adam_protocol::UserContent::text(format!(
                                "Background task {task_id} needs authorization."
                            ))
                        }),
                        task: Some(DeliverTaskEnvelope {
                            authorization_events: Some(vec![TaskAuthorizationEventDelivery {
                                hook_payload: event.clone(),
                                task_id: task_id.clone(),
                            }]),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    delivery_id,
                )
                .await
            }
            WorkflowToolRequest::Ask { .. }
            | WorkflowToolRequest::Input(_)
            | WorkflowToolRequest::InputBatch { .. } => {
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
                let (turn_id, step_index, sequence) = match &message.request_coordinates {
                    Some(coordinates) => (
                        coordinates.turn_id.clone(),
                        coordinates.step_index,
                        coordinates.sequence,
                    ),
                    None => (
                        message.from.turn_id.clone(),
                        message.from.step_index,
                        message.from.sequence,
                    ),
                };
                let delivery = TaskInputRequestDelivery {
                    reply_to: message.reply_to.clone(),
                    sequence,
                    step_index,
                    task_id: task_id.clone(),
                    turn_id: turn_id.clone(),
                    request: None,
                    requests: Some(requests.iter().map(to_task_input_request).collect()),
                };
                self.notify(
                    DeliverPayload {
                        task: Some(DeliverTaskEnvelope {
                            input_requests: Some(vec![delivery]),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    format!("{task_id}:input:{turn_id}:{step_index}:{sequence}"),
                )
                .await
            }
        }
    }

    /// Delivers the task's current view (`notifyTaskParent({ view })`); a terminal view rides in
    /// the task envelope so the parent records it.
    async fn notify_view(&self) -> Result<(), WorkflowError> {
        let view = &self.view;
        let status = serde_json::to_value(view.status())
            .ok()
            .and_then(|value| value.as_str().map(str::to_string))
            .unwrap_or_default();
        self.notify(
            DeliverPayload {
                message: Some(adam_protocol::UserContent::text(format_task_notification(
                    view,
                ))),
                task: view.status().is_terminal().then(|| DeliverTaskEnvelope {
                    views: Some(vec![view.clone()]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            format!("{}:ready:{status}", view.task_id),
        )
        .await
    }

    /// `notifyTaskParent`: one `send` command on the parent's session inbox.
    async fn notify(
        &self,
        payload: DeliverPayload,
        task_delivery_id: String,
    ) -> Result<(), WorkflowError> {
        let payload = serde_json::to_value(payload)
            .map_err(|error| WorkflowError::failed(error.to_string()))?;
        send_owner_message(
            &self.ctx,
            &self.parent_inbox,
            serde_json::json!({
                "kind": "send",
                "payload": payload,
                "taskDeliveryId": task_delivery_id,
            }),
        )
        .await
    }
}

fn to_task_input_request(request: &adam_protocol::InputRequest) -> adam_protocol::TaskInputRequest {
    serde_json::to_value(request).unwrap_or(JsonValue::Null)
}
