//! Snippets for `docs/evals/cases.md`.

use adam_evals::expect::{equals, includes};
use adam_evals::{EvalAbort, EvalAssertions, EvalContext};

// `evals/evals.config.rs` with no shared defaults at all — still required.
adam::eval_config! {}

/// `evals/weather/brooklyn-forecast.eval.rs` — the common case: one turn, one content check.
#[adam::eval]
async fn brooklyn_forecast(t: EvalContext) -> Result<(), EvalAbort> {
    let turn = t.send_text("What is the weather in Brooklyn?").await?;
    t.succeeded();
    t.check(
        turn.message.clone().unwrap_or_default().into(),
        includes("Sunny"),
    );
    Ok(())
}

/// `evals/weather/no-tools-for-greetings.eval.rs` — behavior-only, no content check.
#[adam::eval]
async fn no_tools_for_greetings(t: EvalContext) -> Result<(), EvalAbort> {
    t.send_text("Hello!").await?;
    t.succeeded();
    t.not_called_tool("get_weather");
    Ok(())
}

/// `evals/draft-then-send.eval.rs` — a multi-turn eval; continue through `turn.session`.
#[adam::eval]
async fn draft_then_send(t: EvalContext) -> Result<(), EvalAbort> {
    let draft = t.send_text("Draft the follow-up email.").await?;
    t.check(
        draft.message.clone().unwrap_or_default().into(),
        includes("Best regards"),
    );
    t.judge.criteria("professional tone").at_least(0.6);

    draft.session.send_text("Now send it.").await?;
    t.called_tool("send_email", Default::default());
    Ok(())
}

/// `evals/session-continuity.eval.rs` — `t.require` gates a value the rest of the script
/// depends on.
#[adam::eval]
async fn session_continuity(t: EvalContext) -> Result<(), EvalAbort> {
    let first = t.send_text("My favorite word is marigold.").await?;

    let second = first.session.send_text("What is my favorite word?").await?;
    t.require(
        second.session_id.clone().into(),
        equals(first.session_id.clone().into()),
    )
    .await?;

    t.succeeded();
    second.message_includes("marigold");

    t.judge
        .criteria_with(
            "The assistant remembers the user's favorite word across turns",
            adam_evals::JudgeOpts {
                on: Some(first.session.transcript().into()),
                ..Default::default()
            },
        )
        .at_least(0.8);
    Ok(())
}

/// `evals/prewarm.eval.rs` — creating a session ahead of its first message.
#[adam::eval]
async fn prewarm(t: EvalContext) -> Result<(), EvalAbort> {
    let session = t.session(Default::default()).await?;
    let turn = session.send_text("Greet Alice briefly.").await?;
    t.require(
        turn.session_id.clone().into(),
        equals(session.session_id().into()),
    )
    .await?;
    turn.event(adam_evals::EventMatch::new("session.started").count(1));
    turn.event(adam_evals::EventMatch::new("turn.started").count(1));
    t.succeeded();
    Ok(())
}

/// `evals/cancel-running-tool.eval.rs` — an in-flight turn observed and cancelled before it
/// settles.
#[adam::eval]
async fn cancel_running_tool(t: EvalContext) -> Result<(), EvalAbort> {
    let session = t.session(Default::default()).await?;
    let live = session
        .start("Run the long operation.", Default::default())
        .await?;

    live.wait_for_event("actions.requested", None).await?;

    live.cancel().await?;
    let turn = live.result().await?;
    turn.event_order([
        adam_evals::EventMatch::new("turn.cancelled"),
        adam_evals::EventMatch::new("session.waiting"),
    ]);
    Ok(())
}
