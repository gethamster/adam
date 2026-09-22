use adam_client::transport::Method;
use adam_evals::expect::{equals, satisfies};
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::JsonValue;
use adam_protocol::message::{AuthorizationCompletedData, AuthorizationRequiredData, StreamEventBody};

use crate::task_shared::{fixture_authorization_callback, require_background_task_id, require_session_stream_index, require_task_view, wait_for_completed_task};

const AUTHORIZATION_CODE: &str = "c7-deterministic-code";
const AUTHORIZATION_NAME: &str = "c7-task-authorization";

/// A task-owned interactive authorization keeps its distinct lifecycle and task blocker.
///
/// Ported from eve's `task.authorization.callback.accepted-current-attempt.eval.ts`.
/// Primary transition: `task.authorization.callback.accepted-current-attempt` (dimensions:
/// `{ transport: "local" }`).
#[adam::eval(
    description: "A background child surfaces interactive authorization, resumes through its webhook, and completes without masquerading as ordinary input."
)]
#[allow(unreachable_code)]
async fn task_authorization_callback_accepted_current_attempt(t: EvalContext) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-C7-AUTHORIZATION").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.message_includes("TASK-C7-STARTED");
    started.event(
        adam_evals::r#match::EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": { "kind": "tool-result", "output": { "status": "working" }, "toolName": "approval-worker" }
            })),
    );
    let task_id = require_background_task_id(&started)?;

    let required = wait_for_authorization_required(&t, started.session.clone(), Some(&started)).await?;
    required.turn.event(
        adam_evals::r#match::EventMatch::new("authorization.required")
            .count(1)
            .data(adam::serde_json::json!({
                "authorization": { "userCode": AUTHORIZATION_CODE },
                "name": AUTHORIZATION_NAME,
            })),
    );
    required.turn.not_event(adam_evals::r#match::EventMatch::new("input.requested"));

    let webhook_url = required
        .data
        .webhook_url
        .clone()
        .ok_or_else(|| EvalAbort::failed("C7 authorization.required had no webhook URL."))?;
    let mut url = url::Url::parse(&webhook_url)
        .map_err(|error| EvalAbort::failed(format!("Invalid authorization webhook URL: {error}")))?;
    url.query_pairs_mut().append_pair("code", AUTHORIZATION_CODE);
    let path = fixture_authorization_callback(t.target().url(), url.as_str())?;
    let callback_response = t.target().fetch(&path, Method::Get, None).await?;
    t.require(JsonValue::from(callback_response.status), equals(JsonValue::from(200))).await?;

    let completed = wait_for_authorization_completed(&t, required.session, None).await?;
    completed.turn.event(
        adam_evals::r#match::EventMatch::new("authorization.completed")
            .count(1)
            .data(adam::serde_json::json!({ "name": AUTHORIZATION_NAME, "outcome": "authorized" })),
    );

    let terminal = wait_for_completed_task(&t, completed.session, "TASK-C7-AUTHORIZATION-VERIFY", &task_id).await?;
    let terminal_view = require_task_view(
        terminal.require_tool_call("task_cancel", Default::default())?.output.as_ref(),
        &task_id,
    )?;
    t.require(
        JsonValue::Object(terminal_view),
        satisfies(
            |view| {
                let Some(object) = view.as_object() else {
                    return false;
                };
                let output = object.get("lastOutput").and_then(JsonValue::as_object);
                object.get("status").and_then(JsonValue::as_str) == Some("completed")
                    && output.and_then(|o| o.get("type")).and_then(JsonValue::as_str) == Some("result")
                    && output.and_then(|o| o.get("data")).and_then(JsonValue::as_str)
                        == Some("C7-AUTHORIZATION-COMPLETE")
            },
            "authorized child reaches its deterministic terminal output",
        ),
    )
    .await?;
    t.event(
        adam_evals::r#match::EventMatch::new("authorization.required")
            .count(1)
            .data(adam::serde_json::json!({
                "authorization": { "userCode": AUTHORIZATION_CODE },
                "name": AUTHORIZATION_NAME,
            })),
    );
    t.event(
        adam_evals::r#match::EventMatch::new("authorization.completed")
            .count(1)
            .data(adam::serde_json::json!({ "name": AUTHORIZATION_NAME, "outcome": "authorized" })),
    );
    t.event_order([
        adam_evals::r#match::EventMatch::new("authorization.required"),
        adam_evals::r#match::EventMatch::new("authorization.completed"),
    ]);
    t.not_event(adam_evals::r#match::EventMatch::new("input.requested"));
    t.no_failed_actions();
    Ok(())
}

struct AuthorizationRequiredWait {
    data: AuthorizationRequiredData,
    session: EvalSession,
    turn: EvalTurn,
}

async fn wait_for_authorization_required(
    t: &EvalContext,
    initial_session: EvalSession,
    initial_turn: Option<&EvalTurn>,
) -> Result<AuthorizationRequiredWait, EvalAbort> {
    let mut session = initial_session;
    let mut turn: Option<EvalTurn> = initial_turn.cloned();
    for _attempt in 0..10 {
        if let Some(current) = &turn
            && let Some(data) = current.events.iter().find_map(|event| {
                let StreamEventBody::AuthorizationRequired(data) = &event.body else {
                    return None;
                };
                Some(data.clone())
            })
        {
            return Ok(AuthorizationRequiredWait { data, session, turn: current.clone() });
        }
        let start_index = require_session_stream_index(&session, "Authorization event wait")?;
        let live = t.target().watch_turn(&session.session_id(), Some(start_index))?;
        let next = live.result().await?;
        session = live.session().clone();
        turn = Some(next);
    }
    Err(EvalAbort::failed("Task did not surface authorization.required after ten turns."))
}

struct AuthorizationCompletedWait {
    #[allow(dead_code)]
    data: AuthorizationCompletedData,
    session: EvalSession,
    turn: EvalTurn,
}

async fn wait_for_authorization_completed(
    t: &EvalContext,
    initial_session: EvalSession,
    initial_turn: Option<&EvalTurn>,
) -> Result<AuthorizationCompletedWait, EvalAbort> {
    let mut session = initial_session;
    let mut turn: Option<EvalTurn> = initial_turn.cloned();
    for _attempt in 0..10 {
        if let Some(current) = &turn
            && let Some(data) = current.events.iter().find_map(|event| {
                let StreamEventBody::AuthorizationCompleted(data) = &event.body else {
                    return None;
                };
                Some(data.clone())
            })
        {
            return Ok(AuthorizationCompletedWait { data, session, turn: current.clone() });
        }
        let start_index = require_session_stream_index(&session, "Authorization event wait")?;
        let live = t.target().watch_turn(&session.session_id(), Some(start_index))?;
        let next = live.result().await?;
        session = live.session().clone();
        turn = Some(next);
    }
    Err(EvalAbort::failed("Task did not surface authorization.completed after ten turns."))
}
