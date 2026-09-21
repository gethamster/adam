use adam_evals::EvalAssertions;
use adam_client::types::CreateSessionOptions;
use adam_evals::EventMatch;

#[adam::eval(description: "A resumed client skips old turns when collecting a newly accepted message.")]
async fn stale_client_cursor(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let original = t.session(CreateSessionOptions::default()).await?;
    original
        .send_text("Reply with first-report-ready.")
        .await?
        .expect_ok()?;
    original
        .send_text("Reply with second-report-ready.")
        .await?
        .expect_ok()?;
    let session_id = original.session_id();

    // Attachment reads the first boundary, leaving the second turn behind its cursor.
    let resumed = t.target().attach_session(&session_id, Some(0)).await?;
    let message = "Reply with current-report-ready.";
    let current = resumed.send_text(message).await?;
    current.expect_ok()?;
    current.event(
        EventMatch::new("message.received")
            .data(adam::serde_json::json!({ "message": message }))
            .count(1),
    );
    current.event(
        EventMatch::new("turn.started")
            .data(adam::serde_json::json!({ "sequence": 2 }))
            .count(1),
    );
    current.event(EventMatch::new("session.waiting").count(1));
    Ok(())
}
