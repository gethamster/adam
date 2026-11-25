//! Applying one workflow-tool-run message on the owning session
//! (`execution/session-workflow-tool-run.ts`).
//!
//! A run reports progress, asks for human input, or settles. Reports are streamed as partial
//! action output; a settlement binds to the recorded blocking run and becomes the tool result the
//! turn resumes with; a background run's settlement instead records a [`TaskView`] on the session
//! and self-delivers it as `[Task state]` context (`execution/tasks/child/notify.ts`
//! `notifyTaskParent` folded with the terminal-view half of
//! `execution/tasks/parent/hitl-proxy-steps.ts` `recordTerminalTaskViewsStep`, simplified to a
//! same-session delivery: this port does not yet route a settled task's view down through nested
//! child sessions). A request for input is proxied onto the session's stream exactly the way a
//! delegated child's is.

use adam_protocol::{
    ActionPartialData, DeliverHookPayload, DeliverPayload, DeliverTaskEnvelope,
    RuntimeActionResult, StreamEventBody, SubagentCompletedData, TaskErrorOutput, TaskResultOutput,
    TaskView, TaskViewState, UserContent, WorkflowToolRequest, WorkflowToolRunMessage,
    WorkflowToolRunOutcome, WorkflowToolRunOutcomeMessage, WorkflowToolRunRequestMessage,
};
use adam_tasks::notification::format_task_notification;
use adam_tasks::workflow_tool_runs::{
    WorkflowToolRun, find_background_workflow_tool_run, find_blocking_workflow_tool_run,
    is_inbox_tool_result_from_recorded_workflow_tool_run, read_workflow_task_view,
    record_workflow_task_view, task_results_discarded,
};

use adam_workflow::WorkflowCtx;

use crate::child_session_runtime::ChildSessionRuntime;
use crate::durable_session_store::{
    DurableSession, DurableSessionState, replace_durable_session_snapshot,
};
use crate::error::{SessionError, SessionResult};
use crate::session::state_cursor::SessionStateCursor;
use crate::tools::workflow::owner_inbox::{
    bind_claimed_child_input_request, workflow_tool_run_outcome_to_tool_result,
    workflow_tool_run_request_to_input_request_payload,
};
use crate::tools::workflow::workflow::resume_hook_step;

mod withdraw;

/// What applying one workflow-tool-run message leaves for its caller.
#[derive(Clone, Debug, PartialEq)]
pub enum WorkflowMessageOutcome {
    /// Nothing further to do (a report, a proxied request, or a stale/duplicate settlement).
    None,
    /// A blocking run settled; feed this into the waiting turn as its tool result.
    ToolResult(RuntimeActionResult),
    /// A background task settled; enqueue this as a fresh self-delivery so the next turn sees
    /// the task's outcome as context.
    TaskSettled(DeliverHookPayload),
}

fn task_error(error: adam_tasks::error::TaskError) -> SessionError {
    SessionError::message(error.to_string())
}

/// Applies one message from a workflow tool run.
pub async fn handle_workflow_tool_run_message(
    ctx: &WorkflowCtx,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    message: &WorkflowToolRunMessage,
) -> SessionResult<WorkflowMessageOutcome> {
    handle_workflow_tool_run_message_with_owner(ctx, cursor, children, message, None)
        .await
        .map(|(outcome, _)| outcome)
}

/// The owning Session passes its exact active turn, never a serialized event's claimed owner.
pub(crate) async fn handle_workflow_tool_run_message_with_owner(
    ctx: &WorkflowCtx,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    message: &WorkflowToolRunMessage,
    owning_turn_id: Option<&str>,
) -> SessionResult<(WorkflowMessageOutcome, bool)> {
    let mut cancelled = false;
    let outcome = match message {
        WorkflowToolRunMessage::Report(report) => {
            let live = if let Some(task_id) = &report.from.task_id {
                find_background_workflow_tool_run(cursor.session_state().session_state(), task_id)
                    .map_err(task_error)?
                    .filter(|entry| {
                        entry.address.run_id == report.from.run_id
                            && entry.call_id == report.from.call_id
                    })
                    .map(|entry| {
                        task_results_discarded(&entry.task)
                            .map(|discarded| !discarded && entry.task.outcome.is_none())
                    })
                    .transpose()
                    .map_err(task_error)?
                    .unwrap_or(false)
            } else {
                find_blocking_workflow_tool_run(
                    cursor.session_state().session_state(),
                    &report.from.call_id,
                    Some(&report.from.turn_id),
                )
                .map_err(task_error)?
                .is_some_and(|entry| entry.address.run_id == report.from.run_id)
            };
            if !live {
                return Ok((WorkflowMessageOutcome::None, false));
            }
            let event = StreamEventBody::ActionPartial(ActionPartialData {
                presentation: None,
                result: adam_protocol::ToolResultActionResult {
                    parent_call_id: None,
                    call_id: report.from.call_id.clone(),
                    is_error: None,
                    kind: Default::default(),
                    output: report.update.clone(),
                    tool_name: report.from.tool_name.clone(),
                },
                sequence: report.from.sequence,
                step_index: report.from.step_index,
                turn_id: report.from.turn_id.clone(),
            });
            if let Some(owner) = owning_turn_id {
                // Background work and reports from another turn cannot borrow this owner.
                let eligible = report.from.task_id.is_none() && report.from.turn_id == owner;
                cancelled = cursor
                    .publish_workflow_report(event, owner.to_owned(), eligible)
                    .await?;
            } else {
                // Explicitly ineligible standalone/idle publication has no active-turn capability.
                cursor
                    .emit_session_event_step("emitWorkflowToolRunReport", event)
                    .await?;
            }
            Ok(WorkflowMessageOutcome::None)
        }
        WorkflowToolRunMessage::Outcome(outcome) => {
            handle_workflow_tool_run_outcome(cursor, children, outcome).await
        }
        WorkflowToolRunMessage::Request(request) => {
            handle_workflow_tool_run_request(ctx, cursor, children, request).await?;
            Ok(WorkflowMessageOutcome::None)
        }
    }?;
    Ok((outcome, cancelled))
}

async fn handle_workflow_tool_run_outcome(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    message: &WorkflowToolRunOutcomeMessage,
) -> SessionResult<WorkflowMessageOutcome> {
    if let Some(task_id) = message.from.task_id.clone() {
        return handle_background_workflow_tool_run_outcome(cursor, children, message, &task_id)
            .await;
    }
    let recorded = find_blocking_workflow_tool_run(
        cursor.session_state().session_state(),
        &message.from.call_id,
        Some(&message.from.turn_id),
    )
    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    let Some(recorded) = recorded else {
        return Ok(WorkflowMessageOutcome::None);
    };
    if recorded.address.run_id != message.from.run_id
        || recorded.tool_name != message.from.tool_name
    {
        return Ok(WorkflowMessageOutcome::None);
    }
    if !crate::session::delivery_publication::workflow_call_publication::publish_ended(
        cursor, &recorded, message,
    )
    .await?
    {
        return Ok(WorkflowMessageOutcome::None);
    }
    let result = workflow_tool_run_outcome_to_tool_result(message);

    withdraw::withdraw_finished_run_questions(cursor, children, &recorded.address.run_id, None)
        .await?;

    // A failed or cancelled workflow may leave an agent invocation unfinished; release whatever
    // lease it still owns before the outcome is accepted (`cancelAgentInvocationOwnerStep` +
    // `releaseAgentInvocationOwnerStep`).
    let cancelled = matches!(
        message.result,
        adam_protocol::WorkflowToolRunOutcome::Cancelled { .. }
    );
    children
        .cancel_workflow_agent_owner(
            cursor.serialized_context(),
            cursor.session_state(),
            &message.from.run_id,
        )
        .await?;
    let released = children
        .release_workflow_agent_owner(
            cursor.serialized_context(),
            cursor.session_state(),
            &message.from.run_id,
            cancelled,
        )
        .await?;
    cursor.apply(&released).await?;

    let accepted = is_inbox_tool_result_from_recorded_workflow_tool_run(
        cursor.session_state().session_state(),
        &result,
    )
    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
    Ok(
        match accepted.then_some(RuntimeActionResult::ToolResult(result)) {
            Some(result) => WorkflowMessageOutcome::ToolResult(result),
            None => WorkflowMessageOutcome::None,
        },
    )
}

/// Settles a session-owned (background) workflow tool run: records its [`TaskView`], releases
/// the agent handle it may have owned, emits `subagent.completed` for a settled subagent task,
/// and returns a self-delivery carrying the task's outcome as `[Task state]` context.
async fn handle_background_workflow_tool_run_outcome(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    message: &WorkflowToolRunOutcomeMessage,
    task_id: &str,
) -> SessionResult<WorkflowMessageOutcome> {
    let Some(entry) =
        find_background_workflow_tool_run(cursor.session_state().session_state(), task_id)
            .map_err(task_error)?
    else {
        return Ok(WorkflowMessageOutcome::None);
    };
    if entry.address.run_id != message.from.run_id
        || entry.call_id != message.from.call_id
        || entry.origin.turn_id != message.from.turn_id
        || task_results_discarded(&entry.task).map_err(task_error)?
    {
        return Ok(WorkflowMessageOutcome::None);
    }
    if read_workflow_task_view(&entry.task)
        .map_err(task_error)?
        .is_some()
    {
        // Already settled: a replayed or duplicate outcome delivery.
        return Ok(WorkflowMessageOutcome::None);
    }

    let state = match &message.result {
        WorkflowToolRunOutcome::Completed { output } => TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: output.clone(),
            },
        },
        WorkflowToolRunOutcome::Failed { error } => TaskViewState::Failed {
            last_output: TaskErrorOutput {
                output_type: Default::default(),
                data: error.clone(),
            },
        },
        WorkflowToolRunOutcome::Cancelled { .. } => TaskViewState::Cancelled,
    };
    let view = TaskView {
        task_id: task_id.to_string(),
        metadata: entry.task.metadata.clone(),
        usage: None,
        state,
    };
    let Some(view) = record_terminal_task_view(cursor, children, view).await? else {
        return Ok(WorkflowMessageOutcome::None);
    };
    Ok(WorkflowMessageOutcome::TaskSettled(task_settled_delivery(
        &view,
    )))
}

/// The self-delivery a settled task wakes its parent with (`notifyTaskParent` for a terminal
/// view): the `[Task state]` notification as the message, the view in the task envelope.
pub fn task_settled_delivery(view: &TaskView) -> DeliverHookPayload {
    let status = serde_json::to_value(view.status())
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_default();
    DeliverHookPayload {
        task_delivery_id: Some(format!("{}:ready:{status}", view.task_id)),
        payloads: vec![DeliverPayload {
            message: Some(UserContent::text(format_task_notification(view))),
            task: Some(DeliverTaskEnvelope {
                views: Some(vec![view.clone()]),
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Records one task view onto the cursor's own session state (the `session = { ...session,
/// state: recordWorkflowTaskView(session.state, view) }` half of eve's `cancelOwnedTask` and
/// `recordTerminalTaskViewsStep`), so a later lookup on the same or a later turn sees it without
/// waiting on a round trip through the parent's own session inbox.
pub async fn record_task_view_on_cursor(
    cursor: &mut SessionStateCursor,
    view: &TaskView,
) -> SessionResult<()> {
    let next_state = record_workflow_task_view(cursor.session_state().session_state(), view)
        .map_err(task_error)?;
    let session = cursor.session_state().session().clone();
    let next_session = DurableSession {
        state: next_state,
        ..session
    };
    let next = replace_durable_session_snapshot(cursor.session_state(), &next_session);
    cursor
        .apply(&crate::child_session_runtime::SessionStateTransition {
            serialized_context: None,
            session_state: Some(next),
        })
        .await
}

/// Records one terminal task view on the parent (`recordTerminalTaskViewsStep`): releases the
/// child lease the run still owned, writes the view into the task registry, and emits
/// `subagent.completed` for a completed subagent task. Returns `None` when the view does not bind
/// to an unsettled background run of this session (a replayed or duplicate delivery).
pub async fn record_terminal_task_view(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    view: TaskView,
) -> SessionResult<Option<TaskView>> {
    let task_id = view.task_id.clone();
    let Some(entry) =
        find_background_workflow_tool_run(cursor.session_state().session_state(), &task_id)
            .map_err(task_error)?
    else {
        return Ok(None);
    };
    if task_results_discarded(&entry.task).map_err(task_error)?
        || read_workflow_task_view(&entry.task)
            .map_err(task_error)?
            .is_some()
    {
        return Ok(None);
    }
    if !view.status().is_terminal() {
        return Ok(None);
    }
    // An inbound/public view cannot end a known current task before its own native owner.
    if !crate::session::delivery_publication::task_publication::publish_ended(cursor, &entry, &view)
        .await?
    {
        return Ok(None);
    }

    withdraw::withdraw_finished_run_questions(
        cursor,
        children,
        &entry.address.run_id,
        Some(&task_id),
    )
    .await?;

    let cancelled = matches!(view.state, TaskViewState::Cancelled);
    children
        .cancel_workflow_agent_owner(
            cursor.serialized_context(),
            cursor.session_state(),
            &task_id,
        )
        .await?;
    let released = children
        .release_workflow_agent_owner(
            cursor.serialized_context(),
            cursor.session_state(),
            &task_id,
            cancelled,
        )
        .await?;
    cursor.apply(&released).await?;

    record_task_view_on_cursor(cursor, &view).await?;
    let entry = find_background_workflow_tool_run(cursor.session_state().session_state(), &task_id)
        .map_err(task_error)?
        .ok_or_else(|| SessionError::message("Recorded task outcome has no invocation."))?;

    // Publish the first recorded outcome to the creating call and every committed native
    // message reference. Historical invocations without typed receipts are not backfilled.
    for receipt in entry
        .task
        .receipt
        .iter()
        .chain(entry.task.references.iter())
    {
        publish_task_call_outcome(cursor, children, &entry, &view, receipt).await?;
    }

    if entry.task.metadata.kind == "subagent"
        && let TaskViewState::Completed { last_output } = &view.state
    {
        let output = match &last_output.data {
            adam_protocol::JsonValue::String(text) => text.clone(),
            other => serde_json::to_string(other).unwrap_or_default(),
        };
        let event = StreamEventBody::SubagentCompleted(SubagentCompletedData {
            background_task: None,
            call_id: entry.call_id.clone(),
            output,
            subagent_name: entry.task.metadata.name.clone(),
        });
        let emitted = cursor
            .emit_background_subagent_completed_step(children, event)
            .await?;
        cursor.apply(&emitted).await?;
    }
    Ok(Some(view))
}

/// Projects a retained first terminal view onto one exact native receipt/reference.
pub(crate) async fn publish_task_call_outcome(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    entry: &adam_tasks::workflow_tool_runs::BackgroundWorkflowToolRun,
    view: &TaskView,
    receipt: &adam_protocol::ActionResultData,
) -> SessionResult<()> {
    if read_workflow_task_view(&entry.task)
        .map_err(task_error)?
        .as_ref()
        != Some(view)
    {
        return Err(SessionError::message(
            "Task publication does not match its retained first outcome.",
        ));
    }
    let owner = receipt
        .task
        .as_ref()
        .filter(|owner| {
            owner.matches_result(receipt)
                && owner.kind == entry.task.metadata.kind
                && owner.session_id == cursor.session_state().session().session_id
                && owner.task_id == entry.task.task_id
                && owner.owner_turn_id == entry.origin.turn_id
                && owner.owner_call_id == entry.call_id
                && owner.phase == adam_protocol::TaskCallPhase::Receipt
        })
        .ok_or_else(|| {
            SessionError::message("Task outcome receipt differs from its native invocation.")
        })?;
    let mut result = receipt.clone();
    let mut owner = owner.clone();
    owner.phase = adam_protocol::TaskCallPhase::Outcome;
    result.task = Some(owner);
    // Reuse the ordinary workflow tool's public result/error projection. Internal error
    // objects without a public code collapse to their message rather than being dumped.
    let outcome = match &view.state {
        TaskViewState::Completed { last_output } => WorkflowToolRunOutcome::Completed {
            output: last_output.data.clone(),
        },
        TaskViewState::Failed { last_output } => WorkflowToolRunOutcome::Failed {
            error: last_output.data.clone(),
        },
        TaskViewState::Cancelled => WorkflowToolRunOutcome::Cancelled { reason: None },
        _ => return Err(SessionError::message("Task outcome is not terminal.")),
    };
    let tool = workflow_tool_run_outcome_to_tool_result(&WorkflowToolRunOutcomeMessage {
        from: adam_protocol::WorkflowToolRunRef {
            call_id: receipt.result.call_id().into(),
            execution: adam_protocol::WorkflowToolExecution::Background,
            input: Default::default(), // Unused by this pure result projection; never dispatched.
            run_id: entry.address.run_id.clone(),
            sequence: receipt.sequence,
            step_index: receipt.step_index,
            tool_name: match &receipt.result {
                RuntimeActionResult::ToolResult(tool) => tool.tool_name.clone(),
                _ => {
                    return Err(SessionError::message(
                        "Task outcome has no native tool receipt.",
                    ));
                }
            },
            turn_id: receipt.turn_id.clone(),
            task_id: Some(entry.task.task_id.clone()),
        },
        result: outcome,
    });
    let StreamEventBody::ActionResult(projected) = adam_protocol::create_action_result_event(
        receipt.presentation.clone(),
        false,
        RuntimeActionResult::ToolResult(tool),
        receipt.sequence,
        receipt.step_index,
        &receipt.turn_id,
    ) else {
        unreachable!("action result constructor");
    };
    result.result = projected.result;
    result.status = if matches!(view.state, TaskViewState::Completed { .. }) {
        adam_protocol::ActionResultStatus::Completed
    } else {
        adam_protocol::ActionResultStatus::Failed
    };
    result.error = if result.status == adam_protocol::ActionResultStatus::Failed {
        projected.error
    } else {
        None
    };
    cursor
        .publish_task_result(
            children,
            result,
            crate::session::event_sink::HookTurnCancellation::Ineligible,
        )
        .await?;
    Ok(())
}

/// Applies the task envelope of one inbound delivery before the delivery reaches a turn
/// (`route-child-delivery.ts`, the `payload.task` half): agent requests a background task run
/// delivered on its parent, and terminal task views. The envelope is consumed; what remains is
/// the ordinary delivery (its `[Task state]` notification message, if any).
pub async fn route_task_envelope(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    delivery: DeliverHookPayload,
) -> SessionResult<DeliverHookPayload> {
    delivery
        .validate_original_delivery_auth()
        .map_err(SessionError::message)?;
    if delivery
        .payloads
        .iter()
        .all(|payload| payload.task.is_none())
    {
        return Ok(delivery);
    }
    // Coalescing can put an old request beside its outcome: do not start new work for a task
    // settling in this same delivery.
    let settling: std::collections::BTreeSet<String> = delivery
        .payloads
        .iter()
        .filter_map(|payload| payload.task.as_ref())
        .filter_map(|task| task.views.as_ref())
        .flatten()
        .map(|view| view.task_id.clone())
        .collect();

    // adam's own settled-task self-delivery (`task_settled_delivery`) records its view onto the
    // cursor before the delivery is enqueued, so by the time it is routed here nothing is newly
    // recorded. Its notification is still the first one: the view it carries is exactly the
    // outcome already recorded. A late or duplicate outcome from elsewhere carries a view that
    // differs from the recorded one, and is dropped below exactly as eve drops it.
    let mut self_delivered_views: std::collections::BTreeMap<String, adam_protocol::TaskView> =
        std::collections::BTreeMap::new();
    for view in delivery
        .payloads
        .iter()
        .filter(|payload| payload.message.is_some())
        .filter_map(|payload| payload.task.as_ref())
        .filter_map(|task| task.views.as_ref())
        .flatten()
    {
        let Some(entry) = find_background_workflow_tool_run(
            cursor.session_state().session_state(),
            &view.task_id,
        )
        .map_err(task_error)?
        else {
            continue;
        };
        if task_results_discarded(&entry.task).map_err(task_error)? {
            continue;
        }
        if let Some(recorded) = read_workflow_task_view(&entry.task).map_err(task_error)?
            && format_task_notification(&recorded) == format_task_notification(view)
        {
            self_delivered_views.insert(view.task_id.clone(), view.clone());
        }
    }

    // Views this delivery newly recorded; a notification about any other view is stale.
    let mut recorded_views: std::collections::BTreeMap<String, adam_protocol::TaskView> =
        std::collections::BTreeMap::new();
    for payload in &delivery.payloads {
        let Some(task) = &payload.task else { continue };
        // Task-owned HITL: record the proxy routes, then display the question on this session's
        // own stream (`recordTaskInputRequestStep` + `emitRecordedTaskInputRequestStep`).
        for request in task.input_requests.iter().flatten() {
            if settling.contains(&request.task_id) {
                continue;
            }
            let recorded = crate::tasks::parent::hitl_proxy_steps::record_task_input_request(
                request,
                cursor.session_state(),
            )?;
            let crate::tasks::parent::hitl_proxy_steps::RecordedTaskInputRequest::Accepted {
                request,
                replaced_events,
                session_state,
            } = recorded
            else {
                continue;
            };
            for event in replaced_events {
                let transition = cursor
                    .emit_task_input_request_replaced_step(children, event)
                    .await?;
                cursor.apply(&transition).await?;
            }
            cursor
                .apply(&crate::child_session_runtime::SessionStateTransition {
                    serialized_context: None,
                    session_state: Some(session_state),
                })
                .await?;
            let transition = children
                .emit_task_input_request(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    &request,
                )
                .await?;
            cursor.apply(&transition).await?;
        }
        for request in task.agent_requests.iter().flatten() {
            if matches!(
                request.request,
                adam_protocol::WorkflowToolAgentRequest::AgentInvoke { .. }
            ) && settling.contains(&request.task_id)
            {
                continue;
            }
            let Some(entry) = find_background_workflow_tool_run(
                cursor.session_state().session_state(),
                &request.task_id,
            )
            .map_err(task_error)?
            else {
                continue;
            };
            if task_results_discarded(&entry.task).map_err(task_error)? {
                continue;
            }
            let transition = children
                .apply_task_agent_request(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    cursor.session_writable(),
                    request,
                    &entry.origin.turn_id,
                    entry.origin.step_index,
                )
                .await?;
            cursor.apply(&transition).await?;
        }
        // Authorization is display-only: the callback completes against the child, so the
        // parent re-emits the event without recording a proxy input request.
        for event in task.authorization_events.iter().flatten() {
            if let Some(entry) = find_background_workflow_tool_run(
                cursor.session_state().session_state(),
                &event.task_id,
            )
            .map_err(task_error)?
                && task_results_discarded(&entry.task).map_err(task_error)?
            {
                continue;
            }
            if is_authorization_required(&event.hook_payload) && settling.contains(&event.task_id) {
                continue;
            }
            let transition = children
                .apply_task_authorization_event(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    event,
                )
                .await?;
            cursor.apply(&transition).await?;
        }
        let views: Vec<adam_protocol::TaskView> = task.views.iter().flatten().cloned().collect();
        if !views.is_empty() {
            for view in crate::tasks::parent::hitl_proxy_steps::record_terminal_task_views(
                cursor, children, &views,
            )
            .await?
            {
                recorded_views.insert(view.task_id.clone(), view);
            }
        }
    }

    // The ordinary remainder (`routeDeliverToChildren`): a task notification's message is
    // re-rendered from the views this delivery actually recorded, and dropped when none was, so
    // a duplicate or late outcome never reaches the model; delivery metadata follows its payload.
    let mut payloads: Vec<DeliverPayload> = Vec::new();
    let mut original_indexes = Vec::new();
    let mut delivery_metadata: Vec<adam_protocol::ChannelDeliveryMetadataEntry> = Vec::new();
    for (source_payload_index, source) in delivery.payloads.iter().enumerate() {
        let mut payload = DeliverPayload {
            task: None,
            ..source.clone()
        };
        if payload.message.is_some()
            && let Some(views) = source.task.as_ref().and_then(|task| task.views.as_ref())
        {
            let notifications: Vec<String> = views
                .iter()
                .filter_map(|view| {
                    recorded_views
                        .get(&view.task_id)
                        .or_else(|| self_delivered_views.get(&view.task_id))
                })
                .map(format_task_notification)
                .collect();
            // A duplicate or late outcome (nothing newly recorded, and not adam's own
            // self-delivery of the recorded outcome) drops the message entirely rather than
            // re-sending the payload's own text, so it never reaches the model twice.
            payload.message =
                (!notifications.is_empty()).then(|| UserContent::text(notifications.join("\n\n")));
        }
        if payload == DeliverPayload::default() {
            continue;
        }
        let payload_index = payloads.len() as u64;
        original_indexes.push(source_payload_index);
        payloads.push(payload);
        for metadata in delivery.delivery_metadata.iter().flatten() {
            if metadata.payload_index == source_payload_index as u64 {
                delivery_metadata.push(adam_protocol::ChannelDeliveryMetadataEntry {
                    payload_index,
                    ..metadata.clone()
                });
            }
        }
    }
    Ok(DeliverHookPayload {
        original_delivery_auth: delivery.select_original_delivery_auth(&original_indexes),
        delivery_metadata: (!delivery_metadata.is_empty()).then_some(delivery_metadata),
        payloads,
        ..delivery
    })
}

/// Whether one proxied authorization event is a still-open sign-in prompt.
fn is_authorization_required(
    payload: &adam_protocol::SubagentAuthorizationEventHookPayload,
) -> bool {
    matches!(
        payload.event,
        adam_protocol::SubagentAuthorizationEvent::AuthorizationRequired(_)
    )
}

async fn handle_workflow_tool_run_request(
    ctx: &WorkflowCtx,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<()> {
    // Clear retires every delivery from that task; unrelated ended runs must still be able
    // to acknowledge their existing authorization/agent cleanup through the original paths.
    if let Some(task_id) = &message.from.task_id
        && let Some(entry) =
            find_background_workflow_tool_run(cursor.session_state().session_state(), task_id)
                .map_err(task_error)?
        && task_results_discarded(&entry.task).map_err(task_error)?
    {
        return Ok(());
    }
    match &message.request {
        WorkflowToolRequest::Agent(_) => {
            // `agent-invoke` / `agent-settled` belong to the subagent tier: it owns the handle
            // store the invocation is recorded in. Admission mirrors eve's own check: the run
            // must still be the recorded run for its call id — a background run's own task
            // registry for a background call, the blocking registry otherwise.
            let admitted = recorded_request_run(cursor.session_state(), message)?.is_some();
            let transition = children
                .apply_workflow_agent_request(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    cursor.session_writable(),
                    message,
                    admitted,
                )
                .await?;
            cursor.apply(&transition).await?;
            Ok(())
        }
        WorkflowToolRequest::Interaction { payload } => {
            if recorded_request_run(cursor.session_state(), message)?.is_none() {
                return Ok(());
            }
            let transition = children
                .proxy_subagent_interaction(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    payload,
                    None,
                    message.from.task_id.as_deref(),
                )
                .await?;
            cursor.apply(&transition).await?;
            Ok(())
        }
        WorkflowToolRequest::Authorization { event } => {
            if crate::session::delivery_publication::enabled(cursor.serialized_context()) {
                if !crate::session::nested_question_answers::admit(
                    ctx,
                    cursor.session_state(),
                    message,
                )
                .await?
                {
                    return Ok(());
                }

                let nested = crate::session::nested_workflow_authorizations::admit(
                    ctx,
                    cursor.session_state(),
                    message,
                )
                .await?;
                let admitted = match nested {
                    Some(value) => value,
                    None => crate::session::workflow_authorizations::admit(ctx, message).await?,
                };
                if !admitted {
                    return Ok(());
                }
            }
            // An own blocking report may acknowledge credentials only while its actual run
            // remains recorded. Historical native markers cannot revive a cancelled owner.
            if crate::session::delivery_publication::enabled(cursor.serialized_context())
                && event.child_session_id == message.from.run_id
                && event.call_id == message.from.call_id
                && recorded_request_run(cursor.session_state(), message)?.is_none()
            {
                return Ok(());
            }
            // A scoped child resolution uses the same admitted run namespace as its request.
            if matches!(
                event.event,
                adam_protocol::SubagentAuthorizationEvent::InputResolved(_)
            ) && recorded_request_run(cursor.session_state(), message)?.is_none()
            {
                return Ok(());
            }
            let event =
                crate::tools::workflow::owner_inbox::workflow_tool_run_authorization_payload(
                    message, event,
                );
            // `deliverWorkflowAuthorization`: the run's own sign-in events are re-emitted on the
            // session stream exactly as a delegated child's would be, then acknowledged so the
            // body can go on waiting for the callback. Agent events reuse their invocation reply
            // channel; that is not an acknowledgement.
            let transition = children
                .proxy_subagent_authorization_event(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    &event,
                )
                .await?;
            cursor.apply(&transition).await?;
            if event.child_session_id == message.from.run_id {
                resume_hook_step(ctx, &message.reply_to, adam_protocol::JsonValue::Null)
                    .await
                    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
            }
            Ok(())
        }
        WorkflowToolRequest::Ask { .. }
        | WorkflowToolRequest::Input(_)
        | WorkflowToolRequest::InputBatch { .. } => {
            let Some(recorded) = recorded_request_run(cursor.session_state(), message)? else {
                return Ok(());
            };
            if let WorkflowToolRun::Background(run) = recorded
                && read_workflow_task_view(&run.task)
                    .map_err(task_error)?
                    .is_some()
            {
                return Ok(());
            }
            let payload = workflow_tool_run_request_to_input_request_payload(message)?;
            let payload = bind_claimed_child_input_request(
                message,
                payload,
                &cursor.session_state().session_id,
                cursor.session_state().session_state(),
            )?;
            // A bare `ctx.ask()` hook (no request coordinates) is answered by resuming its own
            // reply hook directly rather than routing through a descendant session's inbox
            // (`session-workflow-tool-run.ts`'s `answerHook` branch of `runProxySubagentEventStep`).
            // Only a `ctx.ask()` request (`createAnswerHookRoute`) carries question metadata; a
            // bare `Input`/`InputBatch` reply hook does not.
            let answer_hook = message.request_coordinates.is_none().then(|| {
                let question = match &message.request {
                    WorkflowToolRequest::Ask { request } => (request.allow_freeform.is_some()
                        || request.options.is_some())
                    .then(|| adam_harness::proxy_input_requests::AnswerHookQuestion {
                        allow_freeform: request.allow_freeform,
                        dismissible: None,
                        options: request.options.clone(),
                    }),
                    _ => None,
                };
                adam_harness::proxy_input_requests::AnswerHookRoute {
                    run_id: message.from.run_id.clone(),
                    question,
                }
            });
            let transition = children
                .proxy_subagent_input_request(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    &payload,
                    answer_hook.as_ref(),
                )
                .await?;
            cursor.apply(&transition).await?;
            let session = cursor.session_state().session().clone();
            let state = adam_harness::clear_context::remember_proxy_coordinates(
                session.state.as_ref(),
                &payload
                    .event
                    .requests
                    .iter()
                    .map(|r| r.request_id.clone())
                    .collect::<Vec<_>>(),
                adam_harness::pending_input_batches::PendingInputBatchEvent {
                    sequence: payload.event.sequence,
                    step_index: payload.event.step_index,
                    turn_id: payload.event.turn_id.clone(),
                },
            )?;
            let native = adam_harness::types::HarnessSession {
                session_id: session.session_id.clone(),
                state,
                ..Default::default()
            };
            let state = adam_harness::prompt_selection::record_proxy_requests(
                &native,
                &payload.event.requests,
                adam_harness::pending_input_batches::PendingInputBatchEvent {
                    sequence: payload.event.sequence,
                    step_index: payload.event.step_index,
                    turn_id: payload.event.turn_id.clone(),
                },
            )
            .unwrap_or(native)
            .state;
            let next = replace_durable_session_snapshot(
                cursor.session_state(),
                &DurableSession { state, ..session },
            );
            cursor
                .apply(&crate::child_session_runtime::SessionStateTransition {
                    serialized_context: None,
                    session_state: Some(next),
                })
                .await?;

            Ok(())
        }
    }
}

/// A session-owned task can outlive its originating turn; its recorded run remains the owner.
/// A turn-owned run removed by cancellation must never introduce another interaction.
fn recorded_request_run(
    state: &DurableSessionState,
    message: &WorkflowToolRunRequestMessage,
) -> SessionResult<Option<WorkflowToolRun>> {
    let recorded = match &message.from.task_id {
        Some(task_id) => find_background_workflow_tool_run(state.session_state(), task_id)
            .map_err(task_error)?
            .map(WorkflowToolRun::Background),
        None => find_blocking_workflow_tool_run(
            state.session_state(),
            &message.from.call_id,
            Some(&message.from.turn_id),
        )
        .map_err(task_error)?
        .map(WorkflowToolRun::Blocking),
    };
    if let Some(WorkflowToolRun::Background(run)) = &recorded
        && task_results_discarded(&run.task).map_err(task_error)?
    {
        return Ok(None);
    }
    Ok(recorded.filter(|run| {
        run.address().run_id == message.from.run_id
            && run.call_id() == message.from.call_id
            && run.tool_name() == message.from.tool_name
            && run.origin().turn_id == message.from.turn_id
    }))
}
