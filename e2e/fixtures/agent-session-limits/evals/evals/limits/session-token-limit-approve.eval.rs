use adam_evals::EvalAssertions;
use adam_evals::EventMatch;

/// Approving a session usage-limit continuation over HTTP while messages queue behind an active
/// turn, under adam's current `session_usage` policy contract (`docs/agent-config.md`, "Session
/// usage limits").
///
/// The hold-open tool keeps the turn active while two messages queue. Its model follow-up is the
/// next policy check, so the same turn holds on one continuation prompt (no turn epilogue).
/// Queued text that answers neither option stays behind that prompt. Approving resumes the held
/// turn's stopped model call; the queued messages then run once, coalesced in order, as the next
/// turn, whose own model call meets the fresh window's policy and holds on a distinct prompt.
#[adam::eval(
    description: "Messages queued behind a held limit prompt keep one prompt; approve resumes the turn and the next window re-prompts.",
    timeout_ms: 120_000
)]
async fn session_token_limit_approve(
    t: adam_evals::EvalContext,
) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();
    let conversation = t.session(Default::default()).await?;
    let active = conversation
        .start(
            "Call the `hold-open` tool exactly once with marker \"limit-race\". Wait for its result, then reply with exactly \"approved\".",
            Default::default(),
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

    let request = crate::helpers::held_limit_prompt(&active).await?;
    let held_events = active.events();
    let prompts = held_events
        .iter()
        .filter(|event| event.event_type() == "input.requested")
        .count();
    if prompts != 1 {
        return Err(adam_evals::EvalAbort::failed(format!(
            "the held turn raises exactly one prompt, found {prompts}"
        )));
    }
    let count = |kind: &str| {
        held_events
            .iter()
            .filter(|event| event.event_type() == kind)
            .count()
    };
    if count("turn.completed") != 0 || count("message.received") != 1 {
        return Err(adam_evals::EvalAbort::failed(
            "queued messages stay behind the prompt and the held turn stays open",
        ));
    }

    let resumed = conversation
        .respond(
            crate::helpers::limit_answer(&request, "continue"),
            Default::default(),
        )
        .await?;
    resumed.expect_ok()?;
    resumed.not_event(EventMatch::new("turn.started"));
    resumed.message_includes("approved");
    if resumed.session_id != active.session_id() {
        return Err(adam_evals::EvalAbort::failed(
            "the resumed turn stays on the same session",
        ));
    }

    // The queued messages run once, coalesced in order, as the next turn. The fresh window's
    // policy is met again before its model call, so it holds on a distinct prompt.
    let queued = conversation.watch_turn(Some(conversation.client_state().stream_index))?;
    let next_request = crate::helpers::held_limit_prompt(&queued).await?;
    if next_request.request_id == request.request_id {
        return Err(adam_evals::EvalAbort::failed(
            "the next window creates a distinct continuation request",
        ));
    }
    let queued_events = queued.events();
    let received: Vec<_> = queued_events
        .iter()
        .filter(|event| event.event_type() == "message.received")
        .collect();
    let coalesced = received.as_slice().first().and_then(|event| {
        let message = adam_evals::r#match::event_data(event)?
            .get("message")?
            .as_str()?
            .to_string();
        Some((
            message.find("Queued message A")?,
            message.find("Queued message B")?,
        ))
    });
    if received.len() != 1 || !coalesced.is_some_and(|(a, b)| b > a) {
        return Err(adam_evals::EvalAbort::failed(
            "the queued messages arrive once, as one message with A before B",
        ));
    }

    // Settle the re-raised prompt so the run does not end parked on unanswered input.
    let declined = conversation
        .respond(
            crate::helpers::limit_answer(&next_request, "stop"),
            Default::default(),
        )
        .await?;
    declined.expect_ok()?;
    declined.event(EventMatch::new("turn.cancelled").count(1));
    conversation.not_event(EventMatch::new("turn.failed"));
    conversation.not_event(EventMatch::new("session.failed"));

    Ok(())
}
