use adam_client::transport::Method;
use adam_evals::EvalAbort;

use crate::task_shared::{approve, require_background_task_id, wait_for_task_input, wait_for_task_notification};

/// Plain session cancellation remains turn-only while the parent is parked.
///
/// Ported from eve's `task.lifecycle.cancel.default-preserves-nonterminal.eval.ts`.
/// Primary transition: `task.lifecycle.cancel.default-preserves-nonterminal` (dimensions:
/// `{ transport: "local", parentPhase: "parked" }`).
#[adam::eval(description: "session.cancel() preserves an admitted background task by default.")]
async fn task_lifecycle_cancel_default_preserves_nonterminal(
    t: adam_evals::EvalContext,
) -> Result<(), EvalAbort> {
    let started = crate::task_shared::send_cohort(&t, "TASK-CANCEL-SETUP").await?;
    started
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    let task_id = require_background_task_id(&started)?;
    let blocked = wait_for_task_input(&t, started.session.clone(), "release").await?;
    let session_id = blocked.session.session_id();

    let response = t
        .target()
        .fetch(&format!("/eve/v1/session/{session_id}/cancel"), Method::Post, None)
        .await?;
    if response.status != 202 {
        return Err(EvalAbort::failed(format!(
            "Plain parked cancellation returned HTTP {}.",
            response.status
        )));
    }

    let answered = blocked
        .session
        .respond(
            vec![approve(&blocked.request.request_id)],
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    answered
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;

    let (session, _turn) = wait_for_task_notification(
        &t,
        blocked.session.clone(),
        &task_id,
        "completed",
        std::slice::from_ref(&answered),
    )
    .await?;
    let follow_up = session
        .send(
            adam_protocol::UserContent::Text("TASK-CANCEL-VERIFY-NOOP".to_string()),
            crate::task_shared::cohort_options(),
        )
        .await?;
    follow_up
        .expect_ok()
        .map_err(|error| EvalAbort::failed(error.to_string()))?;
    Ok(())
}
