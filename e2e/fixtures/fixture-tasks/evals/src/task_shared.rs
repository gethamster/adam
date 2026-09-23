//! Shared background-task eval driver helpers: a Rust port of eve's
//! `e2e/fixtures/fixture-tasks/evals/shared.ts` plus `e2e/fixtures/e2e-config/src/task-receipts.ts`
//! (folded in here since adam has no sibling `e2e-config` crate for it).
//!
//! eve's `TaskEvalSessionDriver` is a structural subset of `EveEvalSession`/turn-carried session
//! handles (`events`, `pendingInputRequests`, `respond`, `send`, `sessionId`, `state`). adam's
//! [`EvalSession`] already exposes exactly that surface directly (it is the same concrete type on
//! both a fresh session and a turn's `.session` field), so these helpers take `&EvalSession`
//! rather than reproducing eve's structural-typing trick.

use adam_evals::expect::{equals, satisfies};
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::JsonValue;
use adam_protocol::RuntimeActionResult;
use adam_protocol::message::{ActionResultStatus, StreamEventBody};

/// Send options with eve's `{ taskDeliveryPolicy: "cohort" }`: this fixture's parents report a
/// task cohort once, after every member has settled.
pub fn cohort_options() -> adam_client::types::SendTurnOptions {
    adam_client::types::SendTurnOptions {
        task_delivery_policy: Some(adam_protocol::TaskDeliveryPolicy::Cohort),
        ..Default::default()
    }
}

/// `t.send(message, { taskDeliveryPolicy: "cohort" })`.
pub async fn send_cohort(t: &EvalContext, message: &str) -> Result<EvalTurn, EvalAbort> {
    t.send(
        adam_protocol::UserContent::Text(message.to_string()),
        cohort_options(),
    )
    .await
}

/// One background-task admission receipt read off a turn's `action.result` events
/// (`taskReceipts`).
#[derive(Clone, Debug)]
pub struct TaskReceipt {
    pub call_id: String,
    pub task_id: String,
    /// Mirrors eve's receipt shape; no ported eval reads it yet.
    #[allow(dead_code)]
    pub tool_name: String,
}

/// Admission receipts are tool results; subagent completion carries the child's final output.
pub fn task_receipts(events: &[adam_protocol::message::StreamEvent]) -> Vec<TaskReceipt> {
    events
        .iter()
        .filter_map(|event| {
            let StreamEventBody::ActionResult(data) = &event.body else {
                return None;
            };
            if data.status != ActionResultStatus::Completed {
                return None;
            }
            let RuntimeActionResult::ToolResult(result) = &data.result else {
                return None;
            };
            let output = result.output.as_object()?;
            if output.get("status").and_then(JsonValue::as_str) != Some("working") {
                return None;
            }
            let task_id = output.get("taskId")?.as_str()?.to_string();
            Some(TaskReceipt {
                call_id: result.call_id.clone(),
                task_id,
                tool_name: result.tool_name.clone(),
            })
        })
        .collect()
}

/// `requireSessionStreamIndex`. eve's `state` can be `undefined`; adam's `client_state()` is
/// always populated once a session has been registered, which every caller here has ensured by
/// the time it asks, so this never actually fails — it is kept fallible to mirror eve's shape
/// and operation label.
pub fn require_session_stream_index(
    session: &EvalSession,
    _operation: &str,
) -> Result<i64, EvalAbort> {
    Ok(session.client_state().stream_index)
}

/// Observe completion on a child's stream without requiring a parent notification.
pub async fn wait_for_child_result(
    t: &EvalContext,
    session_id: &str,
    expected: &str,
) -> Result<EvalTurn, EvalAbort> {
    let mut start_index = 0i64;
    for _attempt in 0..4 {
        let live = t.target().watch_turn(session_id, Some(start_index))?;
        let turn = live.result().await?;
        turn.expect_ok()
            .map_err(|error| EvalAbort::failed(error.to_string()))?;
        start_index = require_session_stream_index(live.session(), "Child completion")?;
        let has_message = turn.message.is_some();
        let completed = turn
            .events
            .iter()
            .any(|event| event.event_type() == "turn.completed");
        if !has_message || !completed {
            continue;
        }
        t.require(
            JsonValue::String(turn.message.clone().unwrap_or_default()),
            equals(JsonValue::String(expected.to_string())),
        )
        .await?;
        return Ok(turn);
    }
    Err(EvalAbort::failed(format!(
        "Child {session_id} did not complete with its expected result."
    )))
}

/// One task-owned pending input request, surfaced after waiting across server-initiated parent
/// turns (`waitForTaskInput`).
pub struct PendingTaskInput {
    /// Mirrors eve's `PendingTaskInput`; no ported eval reads it yet.
    #[allow(dead_code)]
    pub observed_turns: Vec<EvalTurn>,
    pub request: adam_protocol::input::InputRequest,
    pub session: EvalSession,
}

/// Waits across server-initiated parent turns for one task-owned input request.
pub async fn wait_for_task_input(
    t: &EvalContext,
    initial_session: EvalSession,
    tool_name: &str,
) -> Result<PendingTaskInput, EvalAbort> {
    let mut session = initial_session;
    let mut observed_turns = Vec::new();
    for _attempt in 0..5 {
        let pending = session.pending_input_requests();
        let matching: Vec<_> = pending
            .iter()
            .filter(|request| request.action.tool_name == tool_name)
            .cloned()
            .collect();
        if matching.len() > 1 {
            return Err(EvalAbort::failed(format!(
                "Task surfaced {} pending requests for tool \"{tool_name}\".",
                matching.len()
            )));
        }
        if let Some(request) = matching.into_iter().next() {
            if pending.len() != 1 {
                let names = pending
                    .iter()
                    .map(|r| r.action.tool_name.clone())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(EvalAbort::failed(format!(
                    "Task surfaced unexpected pending input alongside tool \"{tool_name}\": {names}."
                )));
            }
            return Ok(PendingTaskInput {
                observed_turns,
                request,
                session,
            });
        }
        if !pending.is_empty() {
            let names = pending
                .iter()
                .map(|r| r.action.tool_name.clone())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(EvalAbort::failed(format!(
                "Expected task input for tool \"{tool_name}\"; received {names}."
            )));
        }

        let session_id = session.session_id();
        let start_index = require_session_stream_index(&session, "Task input wait")?;
        let live = t.target().watch_turn(&session_id, Some(start_index))?;
        let turn = live.result().await?;
        turn.no_failed_actions().label(&format!(
            "task input wait {} has no failed actions",
            observed_turns.len() + 1
        ));
        session = live.session().clone();
        observed_turns.push(turn);
    }
    Err(EvalAbort::failed(format!(
        "Task did not surface input for tool \"{tool_name}\" after five turns."
    )))
}

/// One `approve` [`adam_evals::InputResponse`] for `request_id` (a small convenience these evals
/// reach for repeatedly; eve writes the same object literal inline at every call site).
pub fn approve(request_id: &str) -> adam_evals::InputResponse {
    adam_evals::InputResponse {
        option_id: Some("approve".to_string()),
        request_id: request_id.to_string(),
        text: None,
    }
}

/// Reads the working task receipt returned by a background tool call.
pub fn require_background_task_id(turn: &EvalTurn) -> Result<String, EvalAbort> {
    task_receipts(&turn.events)
        .into_iter()
        .next()
        .map(|receipt| receipt.task_id)
        .ok_or_else(|| EvalAbort::failed("Turn completed without a background task receipt."))
}

/// `fixtureAuthorizationCallback(target, callback)`: the local world's `localhost` callback and
/// the eval's loopback IP reach the same server, so the callback is re-pointed at the eval's own
/// target host before it is fetched. Returns the path (plus query) to fetch against the target.
/// Ported from `e2e/fixtures/agent-workflow-tools/evals/src/shared.rs`'s identical helper (that
/// crate is a sibling fixture, not a shared library this crate can depend on).
pub fn fixture_authorization_callback(target: &str, callback: &str) -> Result<String, EvalAbort> {
    let mut url = url::Url::parse(callback).map_err(|error| {
        EvalAbort::failed(format!("Invalid authorization callback URL: {error}"))
    })?;
    let target_url = url::Url::parse(target)
        .map_err(|error| EvalAbort::failed(format!("Invalid target URL: {error}")))?;
    let loopback = ["localhost", "127.0.0.1", "[::1]"];
    if url.scheme() == "http"
        && target_url.scheme() == "http"
        && loopback.contains(&url.host_str().unwrap_or_default())
        && loopback.contains(&target_url.host_str().unwrap_or_default())
    {
        let host = target_url.host_str().unwrap_or_default().to_string();
        url.set_host(Some(&host))
            .map_err(|error| EvalAbort::failed(format!("Cannot repoint callback host: {error}")))?;
    }
    if url.origin() != target_url.origin() {
        return Err(EvalAbort::failed(
            "Expected the fixture authorization callback on this deployment",
        ));
    }
    Ok(match url.query() {
        Some(query) => format!("{}?{}", url.path(), query),
        None => url.path().to_string(),
    })
}

/// `parseToolErrorOutput`: a tool's error output is sometimes a JSON-encoded string; parse it
/// when it is, otherwise return it unchanged.
pub fn parse_tool_error_output(output: &JsonValue) -> JsonValue {
    match output.as_str() {
        Some(text) => serde_json::from_str(text).unwrap_or_else(|_| output.clone()),
        None => output.clone(),
    }
}

/// Returns the exact model-visible task view from a task-control result (`requireTaskView`).
pub fn require_task_view(
    output: Option<&JsonValue>,
    task_id: &str,
) -> Result<adam_protocol::JsonObject, EvalAbort> {
    let object = output
        .and_then(JsonValue::as_object)
        .ok_or_else(|| EvalAbort::failed("Task control did not return an object."))?;
    let tasks = object
        .get("tasks")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| EvalAbort::failed("Task control did not return a tasks array."))?;
    let matches: Vec<_> = tasks
        .iter()
        .filter(|candidate| {
            candidate
                .as_object()
                .and_then(|c| c.get("taskId"))
                .and_then(JsonValue::as_str)
                == Some(task_id)
        })
        .collect();
    if matches.len() != 1 {
        return Err(EvalAbort::failed(format!(
            "Task control returned {} views for {task_id}.",
            matches.len()
        )));
    }
    Ok(matches[0].as_object().expect("checked above").clone())
}

/// One follow-up turn reached while queued server turns were skipped over (`FollowedQueuedTurn`).
pub struct FollowedQueuedTurn {
    pub observed_turns: Vec<EvalTurn>,
    pub session: EvalSession,
    pub turn: EvalTurn,
}

/// Follows queued server turns until the requested user message owns a turn.
pub async fn send_and_follow_queued_turn(
    t: &EvalContext,
    message: &str,
    initial_session: EvalSession,
    allow_failed_actions: bool,
) -> Result<FollowedQueuedTurn, EvalAbort> {
    let mut session = initial_session;
    let mut turn = session
        .send(
            adam_protocol::UserContent::Text(message.to_string()),
            cohort_options(),
        )
        .await?;
    let mut observed_turns = vec![turn.clone()];
    for attempt in 0..20 {
        if !allow_failed_actions {
            turn.no_failed_actions().label(&format!(
                "queued turn {} has no failed actions",
                attempt + 1
            ));
        }
        let received = turn.events.iter().any(|event| {
            matches!(&event.body, StreamEventBody::MessageReceived(data) if data.message.contains(message))
        });
        if received {
            return Ok(FollowedQueuedTurn {
                observed_turns,
                session,
                turn,
            });
        }

        let session_id = session.session_id();
        let start_index = require_session_stream_index(&session, "Queued turn follow-up")?;
        let live = t.target().watch_turn(&session_id, Some(start_index))?;
        turn = live.result().await?;
        observed_turns.push(turn.clone());
        session = live.session().clone();
    }
    Err(EvalAbort::failed(format!(
        "Queued message \"{message}\" was not received after 20 turns."
    )))
}

/// Waits for one runtime-authored terminal task delivery on the parent stream
/// (`waitForTaskNotification`).
pub async fn wait_for_task_notification(
    t: &EvalContext,
    initial_session: EvalSession,
    task_id: &str,
    status: &str,
    observed_turns: &[EvalTurn],
) -> Result<(EvalSession, EvalTurn), EvalAbort> {
    let mut session = initial_session;
    let expected = format!("Background task {task_id} (");
    let suffix = format!(" is {status}.");
    let matches = |turn: &EvalTurn| {
        turn.events.iter().any(|event| {
            matches!(&event.body, StreamEventBody::MessageReceived(data)
                if data.message.contains(&expected) && data.message.contains(&suffix))
        })
    };
    if let Some(turn) = observed_turns.iter().find(|turn| matches(turn)) {
        return Ok((session, turn.clone()));
    }
    let recorded = session.events().iter().any(|event| {
        matches!(&event.body, StreamEventBody::MessageReceived(data)
            if data.message.contains(&expected) && data.message.contains(&suffix))
    });
    if recorded {
        let turn = observed_turns
            .last()
            .ok_or_else(|| {
                EvalAbort::failed(format!(
                    "Task {task_id} notification was recorded without an observed turn."
                ))
            })?
            .clone();
        return Ok((session, turn));
    }
    for attempt in 0..20 {
        let session_id = session.session_id();
        let start_index = require_session_stream_index(&session, "Task notification wait")?;
        let live = t.target().watch_turn(&session_id, Some(start_index))?;
        let turn = live.result().await?;
        turn.no_failed_actions().label(&format!(
            "task notification wait {} has no failed actions",
            attempt + 1
        ));
        session = live.session().clone();
        if matches(&turn) {
            return Ok((session, turn));
        }
    }
    Err(EvalAbort::failed(format!(
        "Task {task_id} did not deliver terminal status \"{status}\" after 20 turns."
    )))
}

/// Waits for completion, then reads the immutable terminal view through no-op cancellation.
pub async fn wait_for_completed_task(
    t: &EvalContext,
    session: EvalSession,
    verification_message: &str,
    task_id: &str,
) -> Result<EvalTurn, EvalAbort> {
    wait_for_task_status(t, session, verification_message, task_id, "completed").await
}

/// Waits for a terminal status, then reads it through no-op cancellation.
pub async fn wait_for_task_status(
    t: &EvalContext,
    session: EvalSession,
    verification_message: &str,
    task_id: &str,
    status: &str,
) -> Result<EvalTurn, EvalAbort> {
    let mut current_session = session;
    let timeout = std::time::Duration::from_secs(30);
    let deadline = std::time::Instant::now() + timeout;
    let mut attempt = 0u32;
    while std::time::Instant::now() < deadline {
        let followed = send_and_follow_queued_turn(
            t,
            &format!("{verification_message} {task_id}"),
            current_session,
            false,
        )
        .await?;
        for (turn_index, observed) in followed.observed_turns.iter().enumerate() {
            observed.no_failed_actions().label(&format!(
                "task status attempt {}, turn {} has no failed actions",
                attempt + 1,
                turn_index + 1
            ));
        }
        let turn = followed.turn;
        current_session = followed.session;
        let inspected = turn
            .tool_calls
            .iter()
            .find(|call| call.name == "task_cancel");
        let observed_status = inspected.and_then(|call| task_status(call.output.as_ref(), task_id));
        if observed_status.as_deref() == Some(status) {
            let expected_status = status.to_string();
            let expected_task = task_id.to_string();
            let label = format!("task_cancel preserves {status} task {task_id}");
            t.require(
                inspected
                    .and_then(|call| call.output.clone())
                    .unwrap_or(JsonValue::Null),
                satisfies(
                    move |output| {
                        task_status(Some(output), &expected_task).as_deref()
                            == Some(expected_status.as_str())
                    },
                    label,
                ),
            )
            .await?;
            return Ok(turn);
        }
        attempt += 1;
        t.sleep(Some(100)).await?;
    }
    Err(EvalAbort::failed(format!(
        "Task {task_id} did not reach \"{status}\" within {} seconds ({attempt} verification attempts).",
        timeout.as_secs()
    )))
}

fn task_status(output: Option<&JsonValue>, task_id: &str) -> Option<String> {
    let tasks = output?.as_object()?.get("tasks")?.as_array()?;
    tasks
        .iter()
        .find(|candidate| {
            candidate
                .as_object()
                .and_then(|c| c.get("taskId"))
                .and_then(JsonValue::as_str)
                == Some(task_id)
        })
        .and_then(|task| task.as_object())
        .and_then(|task| task.get("status"))
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}
