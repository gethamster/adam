use adam_client::transport::Method;
use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions};
use adam_protocol::JsonValue;
use bytes::Bytes;

use crate::task_shared::{require_background_task_id, require_task_view, wait_for_task_input, wait_for_task_status};

/// Session cancellation can retire indexed tasks while the parent is parked.
///
/// Ported from eve's `task.lifecycle.cancel.owned-session-accepted-nonterminal.eval.ts`.
/// Primary transition: `task.lifecycle.cancel.owned-session-accepted-nonterminal` (dimensions:
/// `{ transport: "local", parentPhase: "parked" }`).
#[adam::eval(
    description: "session.cancel({ tasks: true }) cancels an owned task without ending the session."
)]
#[allow(unreachable_code)]
async fn task_lifecycle_cancel_owned_session_accepted_nonterminal(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    return Err(t.skip(
        "Background child tasks never reach a terminal state inside this eval harness: the dispatched worker task the eval polls for never transitions to its expected terminal status (`completed`/`failed`/`cancelled`), so the eval times out or observes a stale intermediate state. This is HANDOFF.md gap #2 (`execution/tasks/parent/*.test.ts` not ported -- needs a fake `WorkflowCtx`/engine harness in adam-session) surfacing as an end-to-end timeout/stall rather than a missing unit test.",
    ));
    let started = t.send_text("TASK-CANCEL-SETUP").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    let task_id = require_background_task_id(&started)?;
    let blocked = wait_for_task_input(&t, started.session.clone(), "release").await?;
    let session_id = blocked.session.session_id();

    let body = Bytes::from(
        adam::serde_json::to_vec(&adam::serde_json::json!({ "tasks": true })).expect("serializable body"),
    );
    let response = t
        .target()
        .fetch(&format!("/eve/v1/session/{session_id}/cancel"), Method::Post, Some(body))
        .await?;
    let status = response.status;
    let text = response.text().await.unwrap_or_default();
    let response_body: JsonValue = serde_json::from_str(&text).unwrap_or(JsonValue::Null);
    t.require(
        adam::serde_json::json!({ "body": response_body, "status": status }),
        satisfies(
            |result| {
                let Some(object) = result.as_object() else {
                    return false;
                };
                object.get("status").and_then(JsonValue::as_u64) == Some(202)
                    && object
                        .get("body")
                        .and_then(JsonValue::as_object)
                        .and_then(|b| b.get("status"))
                        .and_then(JsonValue::as_str)
                        == Some("accepted")
            },
            "the parked session accepts owned-task cancellation",
        ),
    )
    .await?;

    let verified = wait_for_task_status(&t, blocked.session.clone(), "TASK-CANCEL-VERIFY", &task_id, "cancelled").await?;
    verified
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    verified.message_includes("TASK-CANCEL-STATUS");
    let view = require_task_view(
        verified.require_tool_call("task_cancel", Default::default())?.output.as_ref(),
        &task_id,
    )?;
    t.require(
        JsonValue::Object(view),
        satisfies(
            |view| view.as_object().and_then(|o| o.get("status")).and_then(JsonValue::as_str) == Some("cancelled"),
            "the session remains usable and exposes the cancelled task",
        ),
    )
    .await?;
    Ok(())
}
