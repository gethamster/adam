//! Session-owned task waits use the existing admitted queue and durable timer operations.
use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;

use adam_protocol::{
    JsonValue, RuntimeActionResult, TaskStatus, ToolCallActionRequest, ToolResultActionResult,
};
use adam_tasks::workflow_tool_runs::{get_background_workflow_tool_runs, read_workflow_task_view};
use adam_tools::tools::task_wait::{TASK_WAIT_TOOL_NAME, TaskWaitInput};
use adam_workflow::{SleepFuture, WorkflowCtx};
use futures::{FutureExt, future::select_all};

use super::{ActiveTurn, RuntimeEvent, SessionExecution};
use crate::error::{SessionError, SessionResult};
use crate::session::input_queue::SessionInputQueue;
use crate::session::state_cursor::SessionStateCursor;
use crate::session::turn_step_types::{RuntimeActionResultStepInput, TurnStepPayload};

pub(super) struct RuntimeWaitResult {
    pub(super) results: RuntimeActionResultStepInput,
    pub(super) waited_for_tasks: bool,
    pub(super) task_deliveries: BTreeSet<u64>,
}
struct Wait {
    action: ToolCallActionRequest,
    started_at_ms: i64,
    until: chrono::DateTime<chrono::Utc>,
    timer: Option<Pin<Box<SleepFuture>>>,
    timed_out: bool,
}
#[derive(Default)]
pub(super) struct TaskWaits {
    calls: Vec<Wait>,
    pub(super) requested: bool,
    candidates: BTreeMap<String, Vec<(adam_protocol::TaskView, u64)>>,
}
pub(super) enum WaitEvent {
    Runtime(RuntimeEvent),
    Timeout(String),
}
struct Tasks {
    working: Vec<String>,
    settled: Vec<(String, TaskStatus)>,
    deliveries: BTreeSet<u64>,
}
fn task_error(error: impl std::fmt::Display) -> SessionError {
    SessionError::message(error.to_string())
}
fn result(action: &ToolCallActionRequest, output: String, is_error: bool) -> RuntimeActionResult {
    RuntimeActionResult::ToolResult(ToolResultActionResult {
        call_id: action.call_id.clone(),
        tool_name: action.tool_name.clone(),
        parent_call_id: None,
        is_error: is_error.then_some(true),
        kind: Default::default(),
        output: JsonValue::String(output),
    })
}

// Only an actual owner-recorded terminal view in the admitted queue is unread work. Old
// completed tasks stay in the registry but cannot repeatedly release a new wait.
fn tasks(
    cursor: &SessionStateCursor,
    queue: &SessionInputQueue,
    candidates: &BTreeMap<String, Vec<(adam_protocol::TaskView, u64)>>,
) -> SessionResult<Tasks> {
    let runs = get_background_workflow_tool_runs(cursor.session_state().session_state())
        .map_err(task_error)?;
    let mut snapshot = Tasks {
        working: Vec::new(),
        settled: Vec::new(),
        deliveries: BTreeSet::new(),
    };
    for run in runs {
        let view = read_workflow_task_view(&run.task).map_err(task_error)?;
        match view {
            None => snapshot.working.push(run.task.task_id),
            Some(view) if matches!(view.status(), TaskStatus::Completed | TaskStatus::Failed) => {
                let sequences: Vec<u64> = candidates
                    .get(&view.task_id)
                    .into_iter()
                    .flatten()
                    .filter(|(received, sequence)| {
                        received == &view && queue.delivery(*sequence).is_some()
                    })
                    .map(|(_, seq)| *seq)
                    .collect();
                if !sequences.is_empty() {
                    let status = view.status();
                    snapshot.settled.push((view.task_id, status));
                    snapshot.deliveries.extend(sequences);
                }
            }
            Some(_) => {}
        }
    }
    Ok(snapshot)
}
impl TaskWaits {
    // Routing verifies and consumes task envelopes before ordinary messages reach the model.
    // Retain only this admitted source's selectors, then match its exact owner-recorded view
    // after routing. A consumed/stale delivery is never eligible and no payload becomes authority.
    pub(super) fn capture_deliveries(&mut self, queue: &SessionInputQueue) {
        for admission in queue.task_deliveries() {
            if admission.delivery.task_delivery_id.is_none() {
                continue;
            }
            for view in admission
                .delivery
                .payloads
                .iter()
                .filter_map(|p| p.task.as_ref())
                .flat_map(|t| t.views.iter().flatten())
            {
                let candidates = self.candidates.entry(view.task_id.clone()).or_default();
                if !candidates
                    .iter()
                    .any(|(_, sequence)| *sequence == admission.sequence)
                {
                    candidates.push((view.clone(), admission.sequence));
                }
            }
        }
    }
    pub(super) fn eligible_deliveries(
        &self,
        cursor: &SessionStateCursor,
        queue: &SessionInputQueue,
    ) -> SessionResult<BTreeSet<u64>> {
        Ok(tasks(cursor, queue, &self.candidates)?.deliveries)
    }

    pub(super) async fn start(
        ctx: &WorkflowCtx,
        cursor: &SessionStateCursor,
    ) -> SessionResult<(Self, Vec<RuntimeActionResult>)> {
        let Some(batch) = adam_harness::coordination::get_pending_coordination_batch(
            cursor.session_state().session_state(),
        ) else {
            return Ok((Self::default(), Vec::new()));
        };
        let mut parsed = Vec::new();
        let mut errors = Vec::new();
        for action in batch
            .runtime_actions
            .into_iter()
            .filter(|a| a.tool_name == TASK_WAIT_TOOL_NAME)
        {
            let timeout =
                serde_json::from_value::<TaskWaitInput>(JsonValue::Object(action.input.clone()))
                    .map_err(|_| "Provide an optional positive integer timeoutSeconds.")
                    .and_then(|input| input.timeout_ms());
            match timeout {
                Ok(ms) => parsed.push((action, ms)),
                Err(error) => errors.push(result(&action, error.into(), true)),
            }
        }
        if parsed.is_empty() {
            return Ok((Self::default(), errors));
        }
        let recorded = ctx
            .step(
                "startTaskToolCalls",
                JsonValue::Null,
                |step, _| async move {
                    Ok::<_, adam_workflow::StepError>(serde_json::json!(
                        step.engine().now().timestamp_millis()
                    ))
                },
            )
            .await?;
        let started_at_ms = recorded
            .as_i64()
            .ok_or_else(|| SessionError::message("The task wait start could not be verified."))?;
        let mut calls = Vec::new();
        for (action, ms) in parsed {
            let until = i64::try_from(ms)
                .ok()
                .and_then(|ms| started_at_ms.checked_add(ms))
                .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis);
            if let Some(until) = until {
                calls.push(Wait {
                    action,
                    started_at_ms,
                    until,
                    timer: None,
                    timed_out: false,
                });
            } else {
                errors.push(result(&action, "timeoutSeconds is too large.".into(), true));
            }
        }
        Ok((
            Self {
                requested: !calls.is_empty(),
                calls,
                candidates: BTreeMap::new(),
            },
            errors,
        ))
    }
    pub(super) fn resolve_ready(
        &mut self,
        ctx: &WorkflowCtx,
        cursor: &SessionStateCursor,
        queue: &SessionInputQueue,
        interrupted: bool,
    ) -> SessionResult<Vec<RuntimeActionResult>> {
        if self.calls.is_empty() {
            return Ok(Vec::new());
        }
        let snapshot = tasks(cursor, queue, &self.candidates)?;
        let mut pending = Vec::new();
        let mut results = Vec::new();
        for mut wait in std::mem::take(&mut self.calls) {
            let text = if !snapshot.settled.is_empty() || snapshot.working.is_empty() {
                if snapshot.settled.is_empty() {
                    Some("No tasks are working.".to_string())
                } else {
                    Some(format!(
                        "{}; their results follow. {} task(s) remain working: {}.",
                        snapshot
                            .settled
                            .iter()
                            .map(|(id, status)| format!(
                                "{id} {}",
                                if *status == TaskStatus::Completed {
                                    "completed"
                                } else {
                                    "failed"
                                }
                            ))
                            .collect::<Vec<_>>()
                            .join(", "),
                        snapshot.working.len(),
                        snapshot.working.join(", ")
                    ))
                }
            } else if interrupted {
                Some(format!(
                    "A new message arrived, so the wait ended. {} task(s) remain working: {}. Read the message; waiting did not stop these tasks.",
                    snapshot.working.len(),
                    snapshot.working.join(", ")
                ))
            } else if wait.timed_out {
                Some(format!(
                    "Stopped waiting after {} seconds; {} task(s) remain working: {}. Their results arrive automatically; wait again only if you need them now.",
                    (ctx.now().timestamp_millis() - wait.started_at_ms).max(0) / 1000,
                    snapshot.working.len(),
                    snapshot.working.join(", ")
                ))
            } else {
                None
            };
            if let Some(text) = text {
                results.push(result(&wait.action, text, false));
            } else {
                if wait.timer.is_none() {
                    wait.timer = Some(Box::pin(ctx.sleep_until(wait.until)));
                }
                pending.push(wait);
            }
        }
        self.calls = pending;
        Ok(results)
    }
    pub(super) fn timed_out(&mut self, id: &str) -> SessionResult<()> {
        let wait = self
            .calls
            .iter_mut()
            .find(|w| w.action.call_id == id)
            .ok_or_else(|| SessionError::message("The task wait timer changed its owner."))?;
        wait.timed_out = true;
        Ok(())
    }
    async fn next_timeout(&mut self) -> SessionResult<String> {
        let timers: Vec<_> = self
            .calls
            .iter_mut()
            .filter_map(|wait| {
                let id = wait.action.call_id.clone();
                let timer = wait.timer.as_mut()?;
                Some(
                    async move {
                        timer.as_mut().await?;
                        Ok::<_, adam_workflow::WorkflowError>(id)
                    }
                    .boxed(),
                )
            })
            .collect();
        if timers.is_empty() {
            return futures::future::pending().await;
        }
        let (id, _, _) = select_all(timers).await;
        Ok(id?)
    }
}
impl SessionExecution {
    // Only raw receive races a timer. Once an input wins, its fenced admission and publication
    // finish before timers are inspected again; a timeout cannot drop committed input effects.
    pub(super) async fn next_task_wait_event(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        waits: &mut TaskWaits,
    ) -> SessionResult<WaitEvent> {
        if waits.calls.is_empty() {
            return self
                .next_runtime_event(turn, cursor, queue)
                .await
                .map(WaitEvent::Runtime);
        }
        loop {
            let mut fired = None;
            if turn.abort.is_cancelled() {
                return Ok(WaitEvent::Runtime(RuntimeEvent::Cancelled));
            }
            if let Some(event) = turn.runtime_events.lock().pop() {
                return Ok(WaitEvent::Runtime(event));
            }
            let received = {
                let input = self.inbox.next_received().fuse();
                let timer = waits.next_timeout().fuse();
                futures::pin_mut!(input, timer);
                let timed_out = futures::select_biased! {
                    payload = input => Err(payload),
                    call = timer => Ok(call),
                };
                match timed_out {
                    Err(payload) => payload,
                    // The inbox already took this input's hook: finish reading and admitting it,
                    // then report the timeout. Dropping the read mid-classification loses the
                    // input (a person's answer, say) and latches the inbox as interrupted.
                    Ok(call) if self.inbox.is_classifying() => {
                        fired = Some(call?);
                        input.await
                    }
                    Ok(call) => return Ok(WaitEvent::Timeout(call?)),
                }
            };
            let payload = received?.ok_or_else(|| {
                SessionError::message("Session inbox closed before task wait completed.")
            })?;
            self.admit(turn, cursor, queue, &payload).await?;
            waits.capture_deliveries(queue);
            self.route_admitted_to_children(turn, cursor, queue).await?;
            if let Some(call) = fired {
                return Ok(WaitEvent::Timeout(call));
            }
            if turn.runtime_events.lock().is_empty() {
                return Ok(WaitEvent::Runtime(RuntimeEvent::InputRouted));
            }
        }
    }
    pub(super) async fn take_task_wait_input(
        &self,
        turn: &ActiveTurn,
        cursor: &mut SessionStateCursor,
        queue: &mut SessionInputQueue,
        eligible: &BTreeSet<u64>,
    ) -> SessionResult<Option<TurnStepPayload>> {
        loop {
            let Some(selection) = queue.take_task_wait_delivery(eligible)? else {
                return Ok(None);
            };
            for sequence in &selection.sequences {
                turn.admitted.lock().remove(sequence);
            }
            match super::route_selected_delivery(selection, cursor, self.children.as_ref()).await? {
                super::RoutedTurnSelection::CancelTurn => {
                    turn.abort.cancel();
                    return Ok(None);
                }
                super::RoutedTurnSelection::Consumed => {}
                super::RoutedTurnSelection::Turn(mut selection) => {
                    selection.delivery.task_delivery_policy =
                        Some(adam_protocol::TaskDeliveryPolicy::Auto);
                    return Ok(Some(selection.into_step_payload()));
                }
            }
        }
    }
}
