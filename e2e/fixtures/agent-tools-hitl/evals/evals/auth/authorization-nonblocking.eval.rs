use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EventMatch};

/// An open authorization challenge must not wedge the session: an ordinary message runs as a
/// normal turn while the challenge waits.
#[adam::eval(description: "An ordinary message runs while an authorization challenge stays open.")]
async fn authorization_nonblocking(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text("Call the auth-probe tool exactly once with marker \"nonblocking\". Include its result.")
        .await?;
    let session = parked.session.clone();
    parked.event(EventMatch::new("authorization.required").count(1));
    parked.not_event(EventMatch::new("authorization.completed"));
    parked.event(EventMatch::new("session.waiting").count(1));

    let message = session
        .send_text("Do not call any tools. Reply with exactly AUTH-OPEN-MESSAGE-OK.")
        .await?;
    message.expect_ok()?;
    if message.session_id != parked.session_id {
        return Err(EvalAbort::failed(
            "Message while authorization was open changed session identity.",
        ));
    }
    message.event(EventMatch::new("message.received").count(1));
    message.event(EventMatch::new("message.completed").count(1));
    message.not_event(EventMatch::new("authorization.completed"));
    message.event(EventMatch::new("session.waiting").count(1));
    message.message_includes("AUTH-OPEN-MESSAGE-OK");
    message.used_no_tools();
    Ok(())
}
