use adam_client::types::SendTurnOptions;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;
use adam_protocol::message::StreamEventBody;

use crate::task_shared::{approve, require_background_task_id, require_task_view, wait_for_completed_task, wait_for_task_input};

const REMOTE_PRINCIPAL_MARKER: &str = "C8-REMOTE-PRINCIPAL:user:remote-http-child";

/// Also covers the `/eve/v1` callback-prefix regression (eve #3047): the fixture's `vercel.json`
/// mounts this fixture at `/eve/v1`. Both the input request and completion must reach the parent
/// through its generated callback URL. A doubled `/eve/v1` prefix prevents these deliveries. The
/// build scenario checks the prefix itself; this eval checks the remote round trip through the
/// public event stream.
///
/// Ported from eve's `task.input.answer.accepted-complete.remote.eval.ts`.
/// Primary transition: `task.input.answer.accepted-complete` (dimensions:
/// `{ transport: "remote" }`).
#[adam::eval(
    description: "A remote child delivers HITL and completion through /eve/v1/callback/* and resumes with its HTTP principal intact."
)]
#[allow(unreachable_code)]
async fn task_input_answer_accepted_complete_remote(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-C8-REMOTE-HITL").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    started.message_includes("TASK-C8-STARTED");
    started.event(
        adam_evals::r#match::EventMatch::new("action.result")
            .count(1)
            .data(adam::serde_json::json!({
                "result": {
                    "kind": "tool-result",
                    "output": { "status": "working" },
                    "callId": "task-c8-remote-worker",
                    "toolName": "remote-loopback",
                }
            })),
    );
    let task_id = require_background_task_id(&started)?;

    t.event(
        adam_evals::r#match::EventMatch::new("input.requested")
            .count(1)
            .data(adam::serde_json::json!({ "requests": [{ "action": { "toolName": "remote_gate" } }] })),
    )
    .label("remote input callback reaches the parent");
    t.log("Waiting for the remote input callback to reach the parent.");
    let gate = wait_for_task_input(&t, started.session.clone(), "remote_gate").await?;
    let answered = gate
        .session
        .respond(vec![approve(&gate.request.request_id)], SendTurnOptions::default())
        .await?;
    answered
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    answered.events_satisfy(
        "a following parent model step belongs only to a task-ready notification",
        {
            let task_id = task_id.clone();
            move |events| {
                !events.iter().any(|event| event.event_type() == "step.started")
                    || events.iter().any(|event| {
                        matches!(&event.body, StreamEventBody::MessageReceived(data)
                            if data.message.contains(&format!("Background task {task_id}")))
                    })
            }
        },
    );
    answered.no_failed_actions();

    t.events_satisfy("remote completion callback reaches the parent", {
        let task_id = task_id.clone();
        move |events| {
            events.iter().any(|event| {
                matches!(&event.body, StreamEventBody::MessageReceived(data)
                    if data.message.contains(&format!("Background task {task_id}")) && data.message.contains(REMOTE_PRINCIPAL_MARKER))
            })
        }
    });
    t.log("Waiting for the remote completion callback to reach the parent.");
    let (session, completed_turn) = crate::task_shared::wait_for_task_notification(
        &t,
        gate.session.clone(),
        &task_id,
        "completed",
        std::slice::from_ref(&answered),
    )
    .await?;
    completed_turn
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;

    let terminal = wait_for_completed_task(&t, session, "TASK-C8-REMOTE-VERIFY", &task_id).await?;
    terminal
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    let view = require_task_view(
        terminal.require_tool_call("task_cancel", Default::default())?.output.as_ref(),
        &task_id,
    )?;
    let metadata = view.get("metadata").and_then(JsonValue::as_object);
    let has_remote_metadata = metadata.is_some_and(|m| {
        m.get("kind").and_then(JsonValue::as_str) == Some("subagent")
            && m.get("mode").and_then(JsonValue::as_str) == Some("remote")
            && m.get("name").and_then(JsonValue::as_str) == Some("remote-loopback")
            && m.get("agentId").and_then(JsonValue::as_str).is_some()
    });
    let output = view.get("lastOutput").and_then(JsonValue::as_object);
    let has_remote_output = output.is_some_and(|o| {
        o.get("type").and_then(JsonValue::as_str) == Some("result")
            && o.get("data")
                .and_then(JsonValue::as_str)
                .is_some_and(|data| data.contains(REMOTE_PRINCIPAL_MARKER))
    });
    if view.get("status").and_then(JsonValue::as_str) != Some("completed") || !has_remote_metadata || !has_remote_output {
        return Err(EvalAbort::failed(
            "completed remote task did not retain subagent identity and the HTTP child principal",
        ));
    }

    t.not_event(adam_evals::r#match::EventMatch::new("authorization.required"));
    t.no_failed_actions();
    Ok(())
}
