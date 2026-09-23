use adam_evals::EvalAssertions;
use adam_evals::{EventMatch, InputRequestMatchOptions};

/// Approving a session token-limit continuation over HTTP while messages queue behind an active
/// model turn.
#[adam::eval(
    description: "Messages queued during an active turn preserve one limit prompt, and approve resets the budget.",
    timeout_ms: 90_000
)]
async fn session_token_limit_approve(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();
    let conversation = t.session(Default::default()).await?;
    let active = conversation
        .start(
            "Call the `hold-open` tool exactly once with marker \"limit-race\". Wait for its result, then reply with exactly \"approved\".",
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    active.wait_for_event("actions.requested", None).await?;

    let deliver_while_active = |message: &'static str| {
        let target = target.clone();
        let session_id = active.session_id().to_string();
        async move {
            let (status, _) = crate::helpers::post_json(
                &target,
                &format!("/eve/v1/session/{session_id}"),
                serde_json::json!({ "message": message, "turnPolicy": "queue" }),
            )
            .await?;
            if !(200..300).contains(&status) {
                return Err(adam_evals::EvalAbort::failed(format!(
                    "Concurrent delivery failed ({status})."
                )));
            }
            Ok::<(), adam_evals::EvalAbort>(())
        }
    };

    deliver_while_active("Queued message A: preserve the original reply \"approved\".").await?;
    deliver_while_active("Queued message B: preserve the original reply \"approved\".").await?;

    let prompted = active.result().await?;
    prompted.event(EventMatch::new("input.requested").count(1));
    let request = conversation.require_input_request(InputRequestMatchOptions {
        display: Some("confirmation".into()),
        option_ids: Some(serde_json::json!(["continue", "stop"]).into()),
        tool_name: Some("session_limit_continuation".to_string()),
        ..Default::default()
    })?;

    let active_state = conversation.client_state();
    // These requests have the same local-dev auth, so they can batch while the session-limit
    // prompt remains pending.
    let queued_session = target.watch_turn(&active_state.session_id, Some(active_state.stream_index))?;
    let queued = queued_session.result().await?;
    queued.event(EventMatch::new("message.received").count(1));
    queued.not_event(EventMatch::new("input.requested"));
    queued.events_satisfy(
        "coalesces messages A and B in order while preserving the pending prompt",
        |events| {
            let Some(received) = events
                .iter()
                .find(|event| event.event_type() == "message.received")
            else {
                return false;
            };
            let Some(data) = adam_evals::r#match::event_data(received) else {
                return false;
            };
            let Some(message) = data.get("message").and_then(|v| v.as_str()) else {
                return false;
            };
            match (
                message.find("Queued message A"),
                message.find("Queued message B"),
            ) {
                (Some(a), Some(b)) => b > a,
                _ => false,
            }
        },
    );
    let input_requested_count = prompted
        .events
        .iter()
        .chain(queued.events.iter())
        .filter(|event| event.event_type() == "input.requested")
        .count();
    if input_requested_count != 1 {
        return Err(adam_evals::EvalAbort::failed(format!(
            "expected exactly one input.requested event, found {input_requested_count}"
        )));
    }

    let resumed = queued_session
        .session()
        .respond(
            vec![adam_protocol::InputResponse {
                option_id: Some("continue".to_string()),
                request_id: request.request_id.clone(),
                text: None,
            }],
            adam_client::types::SendTurnOptions::default(),
        )
        .await?;
    resumed.expect_ok()?;
    resumed.event(EventMatch::new("step.started"));
    resumed.not_event(EventMatch::new("input.requested"));
    resumed.message_includes("approved");
    if resumed.session_id != active.session_id() {
        return Err(adam_evals::EvalAbort::failed(
            "the resumed turn stays on the same session",
        ));
    }

    let next_prompt = queued_session
        .session()
        .send_text("Post-approval probe: reply with exactly \"same session\".")
        .await?;
    next_prompt.event(EventMatch::new("input.requested").count(1));
    next_prompt.not_event(EventMatch::new("message.completed"));
    if next_prompt.session_id != active.session_id() {
        return Err(adam_evals::EvalAbort::failed(
            "the next prompt stays on the same session",
        ));
    }
    if next_prompt.status != adam_evals::EvalOutcome::Waiting {
        return Err(adam_evals::EvalAbort::failed(
            "the next prompt parks the session",
        ));
    }

    let next_request = queued_session
        .session()
        .require_input_request(InputRequestMatchOptions {
            display: Some("confirmation".into()),
            option_ids: Some(serde_json::json!(["continue", "stop"]).into()),
            tool_name: Some("session_limit_continuation".to_string()),
            ..Default::default()
        })?;
    if next_request.request_id == request.request_id {
        return Err(adam_evals::EvalAbort::failed(
            "the next token window creates a distinct continuation request",
        ));
    }

    Ok(())
}
