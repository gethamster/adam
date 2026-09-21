use adam_evals::EvalAssertions;
use adam_client::types::CreateSessionOptions;
use adam_protocol::message::{MessageReceivedPart, StreamEventBody};

#[adam::eval(description: "Session runtime smoke: attachments.")]
async fn image_attachment(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let session = t.session(CreateSessionOptions::default()).await?;
    let file_path = concat!(env!("CARGO_MANIFEST_DIR"), "/assets/cat-image.png");
    let turn = session
        .send_file(
            "The attached fixture image depicts a cat. Reply with exactly: cat",
            file_path,
            Some("image/png"),
        )
        .await?;
    turn.expect_ok()?;

    let received = turn
        .events
        .iter()
        .find_map(|event| match &event.body {
            StreamEventBody::MessageReceived(data) => Some(data),
            _ => None,
        })
        .ok_or_else(|| adam_evals::EvalAbort::failed("no message.received event on this turn"))?;
    let file_parts: Vec<&MessageReceivedPart> = received
        .parts
        .as_deref()
        .unwrap_or_default()
        .iter()
        .filter(|part| matches!(part, MessageReceivedPart::File { .. }))
        .collect();
    let is_png = matches!(
        file_parts.first(),
        Some(MessageReceivedPart::File { media_type, .. }) if media_type == "image/png"
    );
    if file_parts.is_empty() || !is_png {
        return Err(adam_evals::EvalAbort::failed(format!(
            "message.received did not project a structured image/png file part. Saw parts: {:?}",
            received.parts
        )));
    }

    t.succeeded();
    turn.message_includes("cat");
    Ok(())
}
