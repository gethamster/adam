//! Delivers task outcomes, updates, and requests through the parent's session inbox
//! (`execution/tasks/child/notify.ts`).
//!
//! eve names this directory "child" because these steps run on the task-owned (background)
//! run's own side, notifying whichever session owns it — never because they run inside a
//! delegated subagent. Two of the four eve exports need an outbound transport this crate does
//! not have (an HTTP client, and the workflow-tool-run answer resume that only the subagent tier
//! wires): [`emit_task_activity_step`] and [`deliver_task_input_responses_step`] take that
//! transport as an injected trait object, following the same layering [`mod@crate::child_session_runtime`]
//! already uses for the subagent tier reaching back down into this crate.

use std::collections::HashSet;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_protocol::ActivityObserverConfig;
use adam_protocol::activity::{ActivityEventV1, ActivityWorkPhase};
use adam_protocol::{
    ApprovalCandidateData, ApprovalSettledData, AuthorizationCompletedData,
    AuthorizationRequiredData, DeliverPayload, DeliverTaskEnvelope, InputResponse, JsonValue,
    RequestCoordinates, SendCommand, SessionAuthContext, SubagentAuthorizationEvent,
    SubagentAuthorizationEventHookPayload, TaskAgentRequestDelivery,
    TaskAuthorizationEventDelivery, TaskInboundAnswerInput, TaskInputRequestDelivery, TaskStatus,
    TaskView, UserContent, WorkflowToolAgentRequest, WorkflowToolRequest, WorkflowToolRunReport,
    WorkflowToolRunRequestMessage, task_authorization_request_id,
};
use adam_tasks::notification::{format_task_notification, format_task_output};
use adam_workflow::{Engine, StepError, WorkflowCtx, WorkflowError};
use chrono::{DateTime, SecondsFormat, Utc};
use parking_lot::RwLock;

use crate::error::{SessionError, SessionResult};
use crate::session_inbox::resume::SessionAddress;
use crate::session_inbox::resume::resume_session_inbox;
use crate::tools::workflow::owner_inbox::workflow_tool_run_input_requests;

/// What one call to [`notify_task_parent`] delivers.
///
/// `Serialize`/`Deserialize` let a caller running inside a durable workflow body (the background
/// owner) round-trip this through a journaled step input so the actual `resume_hook` I/O replays
/// deterministically, matching eve's `"use step"` pragma on `notifyTaskParent`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum TaskParentNotification {
    /// A settled or progress view (`{ view, update? }` in eve).
    View {
        view: TaskView,
        /// A subagent progress report and its zero-based index into the update stream.
        update: Option<(WorkflowToolRunReport, u64)>,
    },
    /// Child authorization together with actual downstream delivery acknowledgements.
    Authorization {
        task_id: String,
        hook_payload: SubagentAuthorizationEventHookPayload,
        answer_receipts: Vec<adam_protocol::TaskAnswerReceipt>,
    },
    /// A request the run makes of its owner, forwarded verbatim.
    Request {
        task_id: String,
        request: WorkflowToolRunRequestMessage,
    },
}

/// Delivers task outcomes, updates, and requests through the parent's session inbox
/// (`notifyTaskParent`). Tolerates an ended parent (its session inbox hook is gone); propagates
/// every other failure so the caller's durable step can retry.
pub async fn notify_task_parent(
    engine: &Engine,
    token: &str,
    input: TaskParentNotification,
) -> SessionResult<()> {
    if let TaskParentNotification::Request { request, .. } = &input
        && matches!(request.request, WorkflowToolRequest::Interaction { .. })
    {
        // Preserve the run/task envelope for the owner's existing private workflow admission.
        // Legacy task input batches cannot express a current child's original subject.
        let payload = serde_json::to_value(adam_protocol::WorkflowToolRunMessage::Request(
            request.clone(),
        ))?;
        return match resume_session_inbox(
            engine,
            &SessionAddress::Token(token.to_string()),
            payload,
        )
        .await
        {
            Ok(_) => Ok(()),
            Err(error) if error.is_inactive_command_target() => Ok(()),
            Err(error) => Err(error),
        };
    }
    let command = task_notification_command(&input);
    let delivery_id = command.task_delivery_id.clone();
    let command_value = serde_json::to_value(&command)?;
    match resume_session_inbox(
        engine,
        &SessionAddress::Token(token.to_string()),
        command_value,
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(error) if error.is_inactive_command_target() => {
            tracing::warn!(
                task_delivery_id = ?delivery_id,
                "task notification target is gone; the parent session already ended"
            );
            Ok(())
        }
        Err(error) => Err(error),
    }
}

fn task_notification_command(input: &TaskParentNotification) -> SendCommand {
    match input {
        TaskParentNotification::View { view, update } => {
            if let Some((report, index)) = update {
                return SendCommand {
                    payload: DeliverPayload {
                        message: Some(UserContent::text(format!(
                            "Background task {} ({}) update: {}",
                            view.task_id,
                            view.metadata.name,
                            format_task_output(&report.update)
                        ))),
                        ..Default::default()
                    },
                    task_delivery_id: Some(format!(
                        "{}:update:{}:{index}:{}",
                        view.task_id, view.task_id, report.from.call_id
                    )),
                    ..Default::default()
                };
            }
            let task = view.status().is_terminal().then(|| DeliverTaskEnvelope {
                views: Some(vec![view.clone()]),
                ..Default::default()
            });
            let status = task_status_wire(view.status());
            SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text(format_task_notification(view))),
                    task,
                    ..Default::default()
                },
                task_delivery_id: Some(format!("{}:ready:{status}", view.task_id)),
                ..Default::default()
            }
        }
        TaskParentNotification::Authorization {
            task_id,
            hook_payload,
            answer_receipts,
        } => {
            let mut command = task_authorization_command(hook_payload, task_id);
            if let Some(event) = command
                .payload
                .task
                .as_mut()
                .and_then(|task| task.authorization_events.as_mut())
                .and_then(|events| events.first_mut())
            {
                event.answer_receipts = answer_receipts
                    .iter()
                    .filter(|report| {
                        report.receipt.belongs_to(&hook_payload.child_session_id)
                            && adam_protocol::is_receipt_identifier(&report.forwarding_id)
                    })
                    .take(64)
                    .cloned()
                    .collect();
            }
            command
        }
        TaskParentNotification::Request { task_id, request } => {
            task_request_command(task_id, request)
        }
    }
}

fn task_request_command(task_id: &str, message: &WorkflowToolRunRequestMessage) -> SendCommand {
    match &message.request {
        WorkflowToolRequest::Authorization { event } => task_authorization_command(
            &crate::tools::workflow::owner_inbox::workflow_tool_run_authorization_payload(
                message, event,
            ),
            task_id,
        ),
        WorkflowToolRequest::Agent(agent_request) => {
            let task_delivery_id = match agent_request {
                WorkflowToolAgentRequest::AgentInvoke { invocation_id, .. } => {
                    format!("{task_id}:agent:{}:{invocation_id}", message.from.run_id)
                }
                WorkflowToolAgentRequest::AgentSettled { result } => format!(
                    "{task_id}:agent:{}:{}:settled",
                    message.from.run_id, result.call_id
                ),
            };
            let delivery = TaskAgentRequestDelivery {
                reply_to: message.reply_to.clone(),
                request: agent_request.clone(),
                task_id: task_id.to_string(),
            };
            SendCommand {
                payload: DeliverPayload {
                    task: Some(DeliverTaskEnvelope {
                        agent_requests: Some(vec![delivery]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                task_delivery_id: Some(task_delivery_id),
                ..Default::default()
            }
        }
        _ => {
            let coordinates =
                message
                    .request_coordinates
                    .clone()
                    .unwrap_or_else(|| RequestCoordinates {
                        sequence: message.from.sequence,
                        step_index: message.from.step_index,
                        turn_id: message.from.turn_id.clone(),
                    });
            let requests = workflow_tool_run_input_requests(message)
                .unwrap_or_default()
                .into_iter()
                .map(|request| serde_json::to_value(request).unwrap_or(JsonValue::Null))
                .collect();
            let delivery = TaskInputRequestDelivery {
                input_source: Some(
                    crate::tools::workflow::owner_inbox::workflow_tool_run_input_source(message),
                ),
                request_owner: message.request_owner.clone(),
                reply_to: message.reply_to.clone(),
                sequence: coordinates.sequence,
                step_index: coordinates.step_index,
                task_id: task_id.to_string(),
                turn_id: coordinates.turn_id.clone(),
                request: None,
                requests: Some(requests),
            };
            let legacy_delivery_id = format!(
                "{task_id}:input:{}:{}:{}",
                coordinates.turn_id, coordinates.step_index, coordinates.sequence
            );
            let delivery_id = match &message.input_source {
                Some(_) => serde_json::to_string(&(&legacy_delivery_id, &delivery.input_source))
                    .expect("string source coordinates serialize"),
                None => legacy_delivery_id,
            };
            SendCommand {
                payload: DeliverPayload {
                    task: Some(DeliverTaskEnvelope {
                        input_requests: Some(vec![delivery]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                task_delivery_id: Some(delivery_id),
                ..Default::default()
            }
        }
    }
}

fn authorization_event_coordinates(event: &SubagentAuthorizationEvent) -> (String, u64, u64) {
    match event {
        SubagentAuthorizationEvent::InputResolved(data) => {
            (data.turn_id.clone(), data.step_index, data.sequence)
        }
        SubagentAuthorizationEvent::ApprovalCandidate(ApprovalCandidateData {
            turn_id,
            step_index,
            sequence,
            ..
        })
        | SubagentAuthorizationEvent::ApprovalSettled(ApprovalSettledData {
            turn_id,
            step_index,
            sequence,
            ..
        })
        | SubagentAuthorizationEvent::AuthorizationRequired(AuthorizationRequiredData {
            turn_id,
            step_index,
            sequence,
            ..
        })
        | SubagentAuthorizationEvent::AuthorizationCompleted(AuthorizationCompletedData {
            turn_id,
            step_index,
            sequence,
            ..
        }) => (turn_id.clone(), *step_index, *sequence),
    }
}

fn authorization_event_type(event: &SubagentAuthorizationEvent) -> &'static str {
    match event {
        SubagentAuthorizationEvent::InputResolved(_) => "input.resolved",
        SubagentAuthorizationEvent::ApprovalCandidate(_) => "approval.candidate",
        SubagentAuthorizationEvent::ApprovalSettled(_) => "approval.settled",
        SubagentAuthorizationEvent::AuthorizationRequired(_) => "authorization.required",
        SubagentAuthorizationEvent::AuthorizationCompleted(_) => "authorization.completed",
    }
}

fn task_authorization_command(
    hook_payload: &SubagentAuthorizationEventHookPayload,
    task_id: &str,
) -> SendCommand {
    let (turn_id, step_index, sequence) = authorization_event_coordinates(&hook_payload.event);
    let event_type = authorization_event_type(&hook_payload.event);
    let message = matches!(
        hook_payload.event,
        SubagentAuthorizationEvent::AuthorizationRequired(_)
    )
    .then(|| UserContent::text(format!("Background task {task_id} needs authorization.")));
    let delivery = TaskAuthorizationEventDelivery {
        answer_receipts: Vec::new(),
        hook_payload: hook_payload.clone(),
        task_id: task_id.to_string(),
    };
    SendCommand {
        payload: DeliverPayload {
            message,
            task: Some(DeliverTaskEnvelope {
                authorization_events: Some(vec![delivery]),
                ..Default::default()
            }),
            ..Default::default()
        },
        task_delivery_id: Some(format!(
            "{task_id}:authorization:{event_type}:{turn_id}:{step_index}:{sequence}:{}",
            task_authorization_request_id(&hook_payload.event)
        )),
        ..Default::default()
    }
}

fn task_status_wire(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Working => "working",
        TaskStatus::InputRequired => "input_required",
        TaskStatus::Completed => "completed",
        TaskStatus::Failed => "failed",
        TaskStatus::Cancelled => "cancelled",
    }
}

/// Posts one batch of best-effort activity events to their configured sink, injected by the
/// caller since this crate has no outbound HTTP transport of its own (`submitActivity`).
///
/// The subagent tier installs the process implementation at boot
/// ([`install_task_activity_submitter`]); it posts one versioned batch to the sink and swallows
/// every failure, so submission never affects the observed session.
pub trait TaskActivitySubmitter: Send + Sync {
    /// The submitter's injected clock, which stamps `startedAt`/`settledAt` on task activity
    /// (eve's `new Date()` inside the step).
    fn now(&self) -> DateTime<Utc>;

    fn submit<'a>(
        &'a self,
        sink: &'a adam_protocol::ActivitySinkV1,
        events: Vec<ActivityEventV1>,
    ) -> BoxFuture<'a, ()>;
}

static TASK_ACTIVITY_SUBMITTER: RwLock<Option<Arc<dyn TaskActivitySubmitter>>> = RwLock::new(None);

/// Installs the process activity submitter (the subagent tier's HTTP `submitActivity`).
pub fn install_task_activity_submitter(submitter: Arc<dyn TaskActivitySubmitter>) {
    *TASK_ACTIVITY_SUBMITTER.write() = Some(submitter);
}

/// Removes the installed activity submitter (tests).
pub fn reset_task_activity_submitter() {
    *TASK_ACTIVITY_SUBMITTER.write() = None;
}

/// The installed activity submitter, if any. Without one, task activity is never submitted:
/// the deployment has no transport to reach a sink with.
pub fn task_activity_submitter() -> Option<Arc<dyn TaskActivitySubmitter>> {
    TASK_ACTIVITY_SUBMITTER.read().clone()
}

/// Formats an activity timestamp as eve's `Date.prototype.toISOString` does.
pub fn activity_timestamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Submits activity to its sink without affecting the observed session (`submitActivity`): a
/// missing sink, an empty batch, or a missing submitter is a no-op.
pub async fn submit_activity(
    sink: Option<&adam_protocol::ActivitySinkV1>,
    events: Vec<ActivityEventV1>,
    submitter: Option<&dyn TaskActivitySubmitter>,
) {
    let (Some(sink), Some(submitter)) = (sink, submitter) else {
        return;
    };
    if events.is_empty() {
        return;
    }
    submitter.submit(sink, events).await;
}

/// Emits task activity without storing a second task-state record (`emitTaskActivityStep`).
///
/// A `None` submitter is a no-op, matching eve's `submitActivity` when `sink` is `undefined`:
/// most callers never observe task activity. The step resolves only once the submission has.
pub async fn emit_task_activity_step(
    view: &TaskView,
    activity_observer: Option<&ActivityObserverConfig>,
    submitter: Option<&dyn TaskActivitySubmitter>,
) {
    let Some(submitter) = submitter else {
        return;
    };
    let settled_at = activity_timestamp(submitter.now());
    let events = project_task_activity(activity_observer, &settled_at, view);
    submit_activity(
        activity_observer.map(|observer| &observer.sink),
        events,
        Some(submitter),
    )
    .await;
}

/// Journals [`emit_task_activity_step`] from a durable workflow body (eve's `"use step"` pragma),
/// using the installed submitter.
///
/// An observer without a work identity projects no events, so no step is journaled for it: an
/// unobserved background run's event log is unchanged.
pub async fn emit_task_activity(
    ctx: &WorkflowCtx,
    view: &TaskView,
    activity_observer: Option<&ActivityObserverConfig>,
) -> Result<(), WorkflowError> {
    let Some(observer) = activity_observer.filter(|observer| observer.work_identity.is_some())
    else {
        return Ok(());
    };
    let payload = serde_json::json!({ "activityObserver": observer, "view": view });
    ctx.step("emitTaskActivityStep", payload, |_step, input| async move {
        let observer: ActivityObserverConfig = input
            .get("activityObserver")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| StepError::fatal(error.to_string()))?
            .ok_or_else(|| StepError::fatal("emitTaskActivityStep is missing its observer"))?;
        let view: TaskView = input
            .get("view")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| StepError::fatal(error.to_string()))?
            .ok_or_else(|| StepError::fatal("emitTaskActivityStep is missing its view"))?;
        let submitter = task_activity_submitter();
        emit_task_activity_step(&view, Some(&observer), submitter.as_deref()).await;
        Ok(JsonValue::Null)
    })
    .await?;
    Ok(())
}

/// Projects one task view into the best-effort activity events its observer should see
/// (`projectTaskActivity`). Pure: no I/O.
pub fn project_task_activity(
    activity_observer: Option<&ActivityObserverConfig>,
    settled_at: &str,
    view: &TaskView,
) -> Vec<ActivityEventV1> {
    let Some(work) = activity_observer.and_then(|observer| observer.work_identity.as_ref()) else {
        return Vec::new();
    };
    let status = view.status();
    if status == TaskStatus::Working {
        return vec![ActivityEventV1::WorkStarted {
            event_id: format!("{}:started", work.id),
            started_at: settled_at.to_string(),
            work: work.clone(),
        }];
    }
    let outcome = match status {
        TaskStatus::Completed => ActivityWorkPhase::Completed,
        TaskStatus::Failed => ActivityWorkPhase::Failed,
        TaskStatus::Cancelled => ActivityWorkPhase::Cancelled,
        _ => return Vec::new(),
    };
    vec![ActivityEventV1::WorkSettled {
        event_id: format!("{}:settled:{}", work.id, task_status_wire(status)),
        outcome,
        settled_at: settled_at.to_string(),
        work_id: work.id.clone(),
    }]
}

/// A remote child's response to an answered task input request, delivered outside the durable
/// engine, injected by the caller since this crate has no outbound HTTP transport of its own.
pub trait RemoteTaskInputDelivery: Send + Sync {
    /// Posts answers once. A successful older or malformed acknowledgement has no receipt.
    fn post_input_responses<'a>(
        &'a self,
        url: &'a str,
        input_responses: &'a [InputResponse],
    ) -> BoxFuture<'a, Result<DeliverTaskInputOutcome, String>>;
    /// Preserves legacy transports while the built-in transport authenticates static forwarding.
    fn post_input_responses_with_responder<'a>(
        &'a self,
        _parent_session_id: &'a str,
        url: &'a str,
        input_responses: &'a [InputResponse],
        _responder: Option<&'a adam_protocol::ResponderIdentity>,
        _child_token: &'a str,
        _target: Option<&'a adam_protocol::RemoteWorkflowAnswerTarget>,
    ) -> BoxFuture<'a, Result<DeliverTaskInputOutcome, String>> {
        self.post_input_responses(url, input_responses)
    }
}

static REMOTE_TASK_INPUT_DELIVERY: std::sync::RwLock<
    Option<std::sync::Arc<dyn RemoteTaskInputDelivery>>,
> = std::sync::RwLock::new(None);

/// Installs the transport a task run uses to answer a remote child through its capability URL
/// (the subagent tier installs its HTTP client).
pub fn install_remote_task_input_delivery(delivery: std::sync::Arc<dyn RemoteTaskInputDelivery>) {
    *REMOTE_TASK_INPUT_DELIVERY
        .write()
        .unwrap_or_else(|error| error.into_inner()) = Some(delivery);
}

/// The installed remote task-input transport, if any.
pub fn remote_task_input_delivery() -> Option<std::sync::Arc<dyn RemoteTaskInputDelivery>> {
    REMOTE_TASK_INPUT_DELIVERY
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

/// What [`deliver_task_input_responses_step`] resolved.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum DeliverTaskInputOutcome {
    Delivered {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        receipt: Option<adam_protocol::AcceptedDeliveryReceipt>,
    },
    Unreachable,
}

impl DeliverTaskInputOutcome {
    pub fn is_delivered(&self) -> bool {
        matches!(self, Self::Delivered { .. })
    }
}

/// Forwards answered input to the blocked child (`deliverTaskInputResponsesStep`).
///
/// The task run performs this itself so the child unblocks and the view leaves
/// `input_required` under one durable decision. Returns `Unreachable` when the child hook is
/// already gone, which leaves the outstanding batch untouched rather than reporting a task as
/// working when nothing received the answer.
pub async fn deliver_task_input_responses_step(
    engine: &Engine,
    parent_session_id: &str,
    remote: Option<&dyn RemoteTaskInputDelivery>,
    answer: &TaskInboundAnswerInput,
    answer_hook_run_id: Option<&str>,
    request_ids: &[String],
) -> SessionResult<DeliverTaskInputOutcome> {
    let responder = match &answer.auth {
        None => answer.workflow_responder.clone(),
        Some(JsonValue::Null) => None,
        Some(value) => {
            let auth =
                serde_json::from_value::<SessionAuthContext>(value.clone()).map_err(|_| {
                    SessionError::message("Invalid authenticated task-answer provenance.")
                })?;
            (auth.principal_type != "anonymous").then(|| (&auth).into())
        }
    };
    let answered: HashSet<&str> = request_ids.iter().map(String::as_str).collect();
    let responses: Vec<InputResponse> = answer
        .input_responses
        .iter()
        .filter(|response| answered.contains(response.request_id.as_str()))
        .cloned()
        .collect();
    // Retrying the same answer is idempotent; another person's answer to the same pending
    // approval is a distinct delivery. The runtime supplied authentication and actual response
    // content determine the identity, rather than request IDs alone.
    use sha2::Digest;
    let mut identity = serde_json::json!({
        "auth": answer.auth,
        "childContinuationToken": answer.child_continuation_token,
        "childSessionInbox": answer.child_session_inbox,
        "responses": responses,
        "forwardingId": answer.forwarding_id,
    });
    if answer.auth.is_none()
        && let Some(responder) = &answer.workflow_responder
    {
        identity["workflowResponder"] = serde_json::to_value(responder)?;
    }
    let identity = serde_json::to_vec(&identity)?;
    let task_delivery_id = format!(
        "{}:answer:{}",
        answer.task_id,
        hex::encode(sha2::Sha256::digest(identity)),
    );

    if let Some(url) = &answer.child_response_url {
        let Some(remote) = remote else {
            return Err(SessionError::message(
                "Remote task input delivery has no configured transport.",
            ));
        };
        return match remote
            .post_input_responses_with_responder(
                parent_session_id,
                url,
                &responses,
                responder.as_ref(),
                &answer.child_continuation_token,
                answer.remote_target.as_ref(),
            )
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(error) => Err(SessionError::message(format!(
                "Remote task input delivery failed: {error}"
            ))),
        };
    }

    if answer_hook_run_id.is_some() {
        for response in &responses {
            let mut payload = serde_json::json!({
                "optionId": response.option_id,
                "text": response.text,
            });
            if let Some(responder) = &responder {
                payload["responder"] = serde_json::to_value(responder)?;
            }
            match engine
                .resume_hook(&answer.child_continuation_token, payload)
                .await
            {
                Ok(_) => {}
                Err(error) if error.is_inactive_target() => {
                    return Ok(DeliverTaskInputOutcome::Unreachable);
                }
                Err(error) => return Err(SessionError::from(error)),
            }
        }
        return Ok(DeliverTaskInputOutcome::Delivered { receipt: None });
    }

    let address = match &answer.child_session_inbox {
        Some(inbox) => SessionAddress::Session(inbox.clone()),
        None => SessionAddress::Token(answer.child_continuation_token.clone()),
    };
    let auth: Option<Option<SessionAuthContext>> = match &answer.auth {
        None => None,
        Some(JsonValue::Null) => Some(None),
        Some(value) => Some(serde_json::from_value(value.clone()).ok()),
    };
    let command = SendCommand {
        auth,
        workflow_responder: answer.workflow_responder.clone(),
        payload: DeliverPayload {
            input_responses: Some(responses),
            ..Default::default()
        },
        task_delivery_id: Some(task_delivery_id),
        ..Default::default()
    };
    let command_value = serde_json::to_value(&command)?;
    match resume_session_inbox(engine, &address, command_value).await {
        Ok(accepted) => Ok(DeliverTaskInputOutcome::Delivered {
            receipt: accepted.receipt,
        }),
        Err(error) if error.is_inactive_command_target() => {
            tracing::warn!(
                task_id = %answer.task_id,
                "task input answer target is gone; the child turn already ended"
            );
            Ok(DeliverTaskInputOutcome::Unreachable)
        }
        Err(error) => Err(error),
    }
}
