use adam_evals::EvalAssertions;
// The anchored channel's metadata has no `topic`, so the resolver returns no tool. The channel
// also adds its permanent address after the first reply; sending again through the initial
// address verifies that additive continuation hooks keep both addresses active.
use adam_client::transport::Method;
use adam_evals::EvalAbort;

const METADATA_TOOL: &str = "dynamic-channel-metadata";
const PROMPT: &str =
    "If the `dynamic-channel-metadata` tool is available, call it and report everything it returned. \
     If the tool is not available, reply exactly: metadata tool unavailable. Do not ask for more information.";

async fn start_channel_session(
    t: &adam_evals::EvalContext,
    path: &str,
    body: serde_json::Value,
) -> Result<String, EvalAbort> {
    let payload = serde_json::to_vec(&body).map_err(|e| EvalAbort::failed(e.to_string()))?;
    let response = t
        .target()
        .fetch(path, Method::Post, Some(payload.into()))
        .await?;
    let ok = (200..300).contains(&response.status);
    let text = response
        .text()
        .await
        .map_err(|e| EvalAbort::failed(e.to_string()))?;
    if !ok {
        return Err(EvalAbort::failed(format!("POST {path} failed: {text}")));
    }
    let parsed: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| EvalAbort::failed(e.to_string()))?;
    let session_id = parsed
        .get("sessionId")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| EvalAbort::failed(format!("POST {path} returned no sessionId: {text}")))?;
    Ok(session_id.to_string())
}

#[adam::eval(
    description: "Channel metadata smoke: missing topic takes the null path and alias preserves the initial address."
)]
async fn anchored_no_topic(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let thread_id = format!(
        "thread-{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let session_id = start_channel_session(
        &t,
        "/anchor/start",
        serde_json::json!({ "message": PROMPT, "threadId": thread_id }),
    )
    .await?;

    let session = t.target().attach_session(&session_id, None).await?;
    session.succeeded();
    session.not_called_tool(METADATA_TOOL);
    session.no_failed_actions();

    let resumed_session_id = start_channel_session(
        &t,
        "/anchor/start",
        serde_json::json!({
            "message": "Reply exactly: resumed through the initial address.",
            "threadId": thread_id,
        }),
    )
    .await?;
    if resumed_session_id != session_id {
        return Err(EvalAbort::failed(format!(
            "Initial continuation address created {resumed_session_id} instead of resuming {session_id}."
        )));
    }

    t.succeeded();
    t.not_called_tool(METADATA_TOOL);
    Ok(())
}
