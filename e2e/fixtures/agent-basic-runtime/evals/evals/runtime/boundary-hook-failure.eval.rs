use adam_evals::EvalAssertions;
use adam_client::types::{CreateSessionOptions, SendTurnOptions};
use adam_evals::EventMatch;
use adam_protocol::UserContent;

#[adam::eval(description: "Boundary hook failures end one turn while the conversation remains resumable.")]
async fn boundary_hook_failure(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    for boundary in ["turn.started", "step.started"] {
        let session = t.session(CreateSessionOptions::default()).await?;
        let failed = session
            .send(
                UserContent::Text("Deny this turn.".to_string()),
                SendTurnOptions {
                    headers: Some(vec![("x-e2e-deny-boundary".to_string(), boundary.to_string())]),
                    ..Default::default()
                },
            )
            .await?;
        failed.event(EventMatch::new("turn.failed").data(adam::serde_json::json!({
            "code": "EVENT_HANDLER_FAILED",
        })).count(1));
        failed.event(EventMatch::new("session.waiting").count(1));
        failed.not_event(EventMatch::new("session.failed"));

        let recovered = session.send_text("Reply with ready.").await?;
        recovered.expect_ok()?;
        recovered.event(
            EventMatch::new("turn.started")
                .data(adam::serde_json::json!({ "sequence": 1 }))
                .count(1),
        );
        recovered.not_event(EventMatch::new("session.started"));
    }
    Ok(())
}
