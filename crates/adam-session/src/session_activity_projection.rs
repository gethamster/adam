//! Projects canonical session events into best-effort activity
//! (`execution/session-activity-projection.ts`, `execution/activity-events.ts`).
//!
//! Every event a session emits is observed once ([`observe_session_activity`], called from the
//! session event sink): when the session carries an activity observer, the event's lifecycle
//! meaning (root-turn or delegated work started/settled, an action started/relabelled/settled, a
//! blocker raised/settled) is submitted to the observer's sink so a channel can render progress
//! without reading the event stream.
//!
//! The projection walks the event's wire JSON exactly as eve's `projectActivityEvents` walks the
//! event object, so a new event field reaches the projection without a typed match here.

use adam_context::keys::{
    ACTIVITY_OBSERVER_KEY, ACTIVITY_PENDING_BLOCKERS_KEY, ACTIVITY_ROOT_TURN_ID_KEY,
    TURN_TASK_DELIVERY_KEY,
};
use adam_context::{ContextReaderExt, SharedContext};
use adam_harness::handles::operation_id::derive_agent_operation_id;
use adam_harness::presentation_text::normalize_presentation_text;
use adam_protocol::activity::{ActivityEventV1, ActivityWorkIdentityV1, ActivityWorkKind};
use adam_protocol::{ActivitySinkV1, StreamEvent};
use adam_tasks::delivery_policy::TaskDeliveryPhase;
use serde_json::{Value, json};

use crate::tasks::child::notify::{TaskActivitySubmitter, submit_activity};

/// Inputs to [`project_session_activity`].
#[derive(Clone, Copy, Debug)]
pub struct ProjectSessionActivityInput<'a> {
    pub event: &'a StreamEvent,
    pub root_turn_id: Option<&'a str>,
    pub session_id: &'a str,
    pub suppress_root_settlement: bool,
    pub work_identity: Option<&'a ActivityWorkIdentityV1>,
}

/// `observeSessionActivity`: projects one emitted event and submits it to the session's activity
/// observer. Best-effort: a session without an observer, a projection with no events, or a
/// missing submitter is a no-op, and the submitter swallows transport failures.
pub async fn observe_session_activity(
    ctx: &SharedContext,
    event: &StreamEvent,
    session_id: &str,
    submitter: Option<&dyn TaskActivitySubmitter>,
) {
    let Some((sink, events)) = prepare_session_activity(ctx, event, session_id) else {
        return;
    };
    submit_activity(Some(&sink), events, submitter).await;
}

/// The synchronous half of [`observe_session_activity`]: reads the observer and turn state off
/// the context at emission time and projects `event`. The event sink calls this inline and hands
/// the submission off (eve's `void observeSessionActivity(...)` reads the context before its
/// first `await`).
pub fn prepare_session_activity(
    ctx: &SharedContext,
    event: &StreamEvent,
    session_id: &str,
) -> Option<(ActivitySinkV1, Vec<ActivityEventV1>)> {
    let (observer, root_turn_id, task_delivery, has_pending_blockers) = {
        let guard = ctx.lock();
        let observer = guard.get(&ACTIVITY_OBSERVER_KEY).cloned()?;
        (
            observer,
            guard.get(&ACTIVITY_ROOT_TURN_ID_KEY).cloned(),
            guard.get(&TURN_TASK_DELIVERY_KEY).copied(),
            guard
                .get(&ACTIVITY_PENDING_BLOCKERS_KEY)
                .is_some_and(|blockers| !blockers.is_empty()),
        )
    };
    // An internal background-task delivery turn is not new root work.
    if observer.work_identity.is_none()
        && root_turn_id.is_none()
        && matches!(
            task_delivery,
            Some(TaskDeliveryPhase::Pending | TaskDeliveryPhase::Settled)
        )
    {
        return None;
    }
    let events = project_session_activity(ProjectSessionActivityInput {
        event,
        root_turn_id: root_turn_id.as_deref(),
        session_id,
        suppress_root_settlement: matches!(
            task_delivery,
            Some(TaskDeliveryPhase::Initiating | TaskDeliveryPhase::Pending)
        ) || has_pending_blockers,
        work_identity: observer.work_identity.as_ref(),
    });
    if events.is_empty() {
        return None;
    }
    Some((observer.sink, events))
}

/// `projectSessionActivity`.
pub fn project_session_activity(input: ProjectSessionActivityInput<'_>) -> Vec<ActivityEventV1> {
    let event = match serde_json::to_value(input.event) {
        Ok(event) => event,
        Err(_) => return Vec::new(),
    };
    let Some(work) = work_for(&input, &event) else {
        return Vec::new();
    };
    let event_type = event.get("type").and_then(Value::as_str).unwrap_or("");
    let at = input.event.at().unwrap_or("").to_string();
    let mut events = Vec::new();
    let is_root = work.kind == ActivityWorkKind::RootTurn;
    if (is_root && event_type == "turn.started")
        || (!is_root && matches!(event_type, "session.started" | "turn.started"))
    {
        push(
            &mut events,
            json!({
                "eventId": format!("{}:started", work.id),
                "kind": "work.started",
                "startedAt": at,
                "work": work,
            }),
        );
    }
    if input.suppress_root_settlement
        && is_root
        && matches!(
            event_type,
            "turn.completed" | "turn.failed" | "turn.cancelled"
        )
    {
        return events;
    }
    events.extend(project_activity_events(
        &at,
        &event,
        input.event.id(),
        &work,
    ));
    events
}

fn work_for(
    input: &ProjectSessionActivityInput<'_>,
    event: &Value,
) -> Option<ActivityWorkIdentityV1> {
    let turn_id = event
        .get("data")
        .and_then(|data| data.get("turnId"))
        .and_then(Value::as_str)
        .map(str::to_string);
    if let Some(identity) = input.work_identity {
        let mut work = identity.clone();
        work.session_id = Some(input.session_id.to_string());
        work.turn_id = turn_id.or_else(|| identity.turn_id.clone());
        return Some(work);
    }
    let turn_id = turn_id?;
    let root_turn_id = input
        .root_turn_id
        .map(str::to_string)
        .unwrap_or_else(|| turn_id.clone());
    Some(ActivityWorkIdentityV1 {
        extra: Default::default(),
        call_id: None,
        id: crate::tasks::parent::tool_execution::derive_root_turn_activity_work_id(
            input.session_id,
            &root_turn_id,
        ),
        kind: ActivityWorkKind::RootTurn,
        label: None,
        name: None,
        parent_id: None,
        root_session_id: input.session_id.to_string(),
        root_turn_id,
        session_id: Some(input.session_id.to_string()),
        turn_id: Some(turn_id),
    })
}

/// `projectActivityEvents`: the lifecycle meaning of one event under `lineage`.
pub fn project_activity_events(
    at: &str,
    event: &Value,
    event_id: Option<&str>,
    lineage: &ActivityWorkIdentityV1,
) -> Vec<ActivityEventV1> {
    let event_type = event.get("type").and_then(Value::as_str).unwrap_or("");
    let null = Value::Null;
    let data = event.get("data").unwrap_or(&null);
    let str_at =
        |value: &Value, key: &str| value.get(key).and_then(Value::as_str).map(str::to_string);
    let presentation_label = |call_id: &str| {
        activity_label(
            data.get("presentation")
                .and_then(|presentation| presentation.get(call_id))
                .and_then(|entry| entry.get("label"))
                .and_then(Value::as_str),
        )
    };
    let update_suffix = event_id.unwrap_or(at);
    let mut out = Vec::new();
    match event_type {
        "actions.requested" => {
            for action in data
                .get("actions")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let kind = action.get("kind").and_then(Value::as_str).unwrap_or("");
                if matches!(kind, "subagent-call" | "remote-agent-call") {
                    continue;
                }
                let is_skill = kind == "load-skill";
                let raw_name = if is_skill {
                    "load_skill".to_string()
                } else {
                    str_at(action, "toolName").unwrap_or_default()
                };
                let mut name = normalize_presentation_text(&raw_name);
                if name.is_empty() {
                    name = if is_skill { "Skill" } else { "Tool" }.to_string();
                }
                let call_id = str_at(action, "callId").unwrap_or_default();
                let id = action_id(&lineage.id, &call_id);
                push(
                    &mut out,
                    json!({
                        "action": {
                            "id": id,
                            "kind": if is_skill { "skill" } else { "tool" },
                            "name": name,
                            "parentWorkId": lineage.id,
                            "rootTurnId": lineage.root_turn_id,
                            "stepIndex": data.get("stepIndex").cloned().unwrap_or(json!(0)),
                        },
                        "eventId": format!("{id}:started"),
                        "kind": "action.started",
                        "startedAt": at,
                    }),
                );
                if let Some(label) = presentation_label(&call_id) {
                    push(
                        &mut out,
                        json!({
                            "actionId": id,
                            "eventId": format!("{id}:label"),
                            "kind": "action.label.updated",
                            "label": label,
                        }),
                    );
                }
            }
        }
        "action.partial" => {
            let call_id = data
                .get("result")
                .and_then(|result| str_at(result, "callId"))
                .unwrap_or_default();
            let id = action_id(&lineage.id, &call_id);
            if let Some(label) = presentation_label(&call_id) {
                push(
                    &mut out,
                    json!({
                        "actionId": id,
                        "eventId": format!("{id}:update:{update_suffix}"),
                        "kind": "action.label.updated",
                        "label": label,
                    }),
                );
            }
        }
        "action.result" => {
            let result = data.get("result").unwrap_or(&null);
            let call_id = str_at(result, "callId").unwrap_or_default();
            if result.get("kind").and_then(Value::as_str) == Some("subagent-result") {
                if result
                    .get("backgroundTask")
                    .is_some_and(|task| !task.is_null())
                {
                    return out;
                }
                let parent_session_id = lineage
                    .session_id
                    .as_deref()
                    .unwrap_or(&lineage.root_session_id);
                let parent_turn_id = lineage.turn_id.as_deref().unwrap_or(&lineage.root_turn_id);
                let work_id = format!(
                    "work:{}",
                    derive_agent_operation_id(&call_id, parent_session_id, parent_turn_id)
                );
                let outcome = if result.get("origin").and_then(Value::as_str) == Some("dispatch") {
                    "failed"
                } else {
                    match result
                        .get("outcome")
                        .and_then(|outcome| outcome.get("result"))
                        .and_then(|result| result.get("kind"))
                        .and_then(Value::as_str)
                    {
                        Some("succeeded") => "completed",
                        Some("cancelled") => "cancelled",
                        _ => "failed",
                    }
                };
                push(
                    &mut out,
                    json!({
                        "eventId": format!("{work_id}:settled:{outcome}"),
                        "kind": "work.settled",
                        "outcome": outcome,
                        "settledAt": at,
                        "workId": work_id,
                    }),
                );
                return out;
            }
            let id = action_id(&lineage.id, &call_id);
            if let Some(label) = presentation_label(&call_id) {
                push(
                    &mut out,
                    json!({
                        "actionId": id,
                        "eventId": format!("{id}:result:{update_suffix}"),
                        "kind": "action.label.updated",
                        "label": label,
                    }),
                );
            }
            let status = data.get("status").and_then(Value::as_str).unwrap_or("");
            push(
                &mut out,
                json!({
                    "actionId": id,
                    "eventId": format!("{id}:settled:{status}"),
                    "kind": "action.settled",
                    "outcome": status,
                    "settledAt": at,
                }),
            );
        }
        "authorization.required" | "authorization.completed" => {
            let request_id = str_at(data, "attemptId")
                .or_else(|| str_at(data, "candidateId"))
                .unwrap_or_else(|| {
                    format!(
                        "{}:{}:{}",
                        str_at(data, "turnId").unwrap_or_default(),
                        data.get("stepIndex").and_then(Value::as_u64).unwrap_or(0),
                        str_at(data, "name").unwrap_or_default(),
                    )
                });
            let id = blocker_id("authorization", &lineage.id, &request_id);
            if event_type == "authorization.required" {
                let display = data
                    .get("authorization")
                    .and_then(|authorization| authorization.get("displayName"))
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| str_at(data, "name"));
                let mut blocker = json!({
                    "id": id,
                    "kind": "authorization",
                    "parentWorkId": lineage.id,
                    "rootTurnId": lineage.root_turn_id,
                });
                if let Some(label) = activity_label(display.as_deref()) {
                    blocker["label"] = json!(label);
                }
                push(
                    &mut out,
                    json!({
                        "blocker": blocker,
                        "eventId": format!("{id}:started"),
                        "kind": "blocker.started",
                        "startedAt": at,
                    }),
                );
            } else {
                let outcome = match data.get("outcome").and_then(Value::as_str) {
                    Some("authorized") => "completed",
                    Some("failed") => "failed",
                    _ => "cancelled",
                };
                push(&mut out, blocker_settled(&id, outcome, at));
            }
        }
        "approval.candidate" => {
            if data.get("outcome").and_then(Value::as_str) == Some("pending") {
                let request_id = str_at(data, "requestId").unwrap_or_default();
                let id = blocker_id("approval", &lineage.id, &request_id);
                push(
                    &mut out,
                    json!({
                        "blocker": {
                            "id": id,
                            "kind": "approval",
                            "parentWorkId": lineage.id,
                            "rootTurnId": lineage.root_turn_id,
                        },
                        "eventId": format!("{id}:started"),
                        "kind": "blocker.started",
                        "startedAt": at,
                    }),
                );
            }
        }
        "approval.settled" => {
            let request_id = str_at(data, "requestId").unwrap_or_default();
            let id = blocker_id("approval", &lineage.id, &request_id);
            let outcome = if data.get("outcome").and_then(Value::as_str) == Some("approved") {
                "completed"
            } else {
                "cancelled"
            };
            push(&mut out, blocker_settled(&id, outcome, at));
        }
        "input.requested" => {
            for request in data
                .get("requests")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let kind = if request.get("kind").and_then(Value::as_str) == Some("tool-approval") {
                    "approval"
                } else {
                    "input"
                };
                let request_id = str_at(request, "requestId").unwrap_or_default();
                let id = blocker_id(kind, &lineage.id, &request_id);
                let call_id = request
                    .get("action")
                    .and_then(|action| str_at(action, "callId"))
                    .unwrap_or_default();
                let mut blocker = json!({
                    "id": id,
                    "kind": kind,
                    "parentActionId": action_id(&lineage.id, &call_id),
                    "parentWorkId": lineage.id,
                    "rootTurnId": lineage.root_turn_id,
                });
                if let Some(label) = activity_label(request.get("prompt").and_then(Value::as_str)) {
                    blocker["label"] = json!(label);
                }
                push(
                    &mut out,
                    json!({
                        "blocker": blocker,
                        "eventId": format!("{id}:started"),
                        "kind": "blocker.started",
                        "startedAt": at,
                    }),
                );
            }
        }
        "input.resolved" => {
            for resolution in data
                .get("resolutions")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let kind =
                    if resolution.get("kind").and_then(Value::as_str) == Some("tool-approval") {
                        "approval"
                    } else {
                        "input"
                    };
                let request_id = str_at(resolution, "requestId").unwrap_or_default();
                let id = blocker_id(kind, &lineage.id, &request_id);
                let outcome = match resolution.get("outcome").and_then(Value::as_str) {
                    Some("answered" | "approved") => "completed",
                    Some("invalid") => "failed",
                    _ => "cancelled",
                };
                push(&mut out, blocker_settled(&id, outcome, at));
            }
        }
        "turn.completed" | "turn.failed" | "turn.cancelled"
            if lineage.kind == ActivityWorkKind::RootTurn =>
        {
            let outcome = match event_type {
                "turn.completed" => "completed",
                "turn.failed" => "failed",
                _ => "cancelled",
            };
            push(
                &mut out,
                json!({
                    "eventId": format!("{}:settled:{outcome}", lineage.id),
                    "kind": "work.settled",
                    "outcome": outcome,
                    "settledAt": at,
                    "workId": lineage.id,
                }),
            );
        }
        _ => {}
    }
    out
}

fn blocker_settled(id: &str, outcome: &str, at: &str) -> Value {
    json!({
        "blockerId": id,
        "eventId": format!("{id}:settled:{outcome}"),
        "kind": "blocker.settled",
        "outcome": outcome,
        "settledAt": at,
    })
}

/// Appends one projected event; a shape the protocol does not accept is dropped (eve's
/// `submitActivity` validates the batch the same way before it leaves the process).
fn push(out: &mut Vec<ActivityEventV1>, value: Value) {
    match serde_json::from_value(value) {
        Ok(event) => out.push(event),
        Err(error) => tracing::debug!(%error, "dropping an unrepresentable activity projection"),
    }
}

fn activity_label(value: Option<&str>) -> Option<String> {
    let normalized = normalize_presentation_text(value?);
    (!normalized.is_empty()).then_some(normalized)
}

fn action_id(parent_work_id: &str, call_id: &str) -> String {
    format!("action:{parent_work_id}:{call_id}")
}

fn blocker_id(kind: &str, parent_work_id: &str, request_id: &str) -> String {
    format!("{kind}:{parent_work_id}:{request_id}")
}

#[cfg(test)]
#[path = "session_activity_projection_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "activity_events_tests.rs"]
mod activity_events_tests;
