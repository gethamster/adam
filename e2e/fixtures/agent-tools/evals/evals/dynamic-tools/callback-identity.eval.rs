use adam_evals::EvalAssertions;
// Dynamic callbacks keep their session's implementation when another session registers the same
// tool name. Not tagged `real-model` in eve (unlike most of this fixture's evals): it is the one
// designed to run deterministically, driving the agent's scripted `callback_identity` /
// `callback-guarded` / `callback-open` branch (see agent/agent.rs and this fixture's mock.json).
use adam_client::transport::Method;
use adam_evals::{EvalAbort, ToolCallMatchOptions};

const MESSAGE: &str = "Call the `callback_identity` tool and report its implementation and topic.";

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
    description: "Dynamic callbacks keep their session's implementation when another session registers the same tool name."
)]
async fn callback_identity(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let guarded_id = start_channel_session(
        &t,
        "/metadata-provider/start",
        serde_json::json!({ "message": MESSAGE, "topic": "callback-guarded" }),
    )
    .await?;
    let guarded = t.target().attach_session(&guarded_id, None).await?;
    guarded.succeeded();
    guarded.called_tool(
        "callback_identity",
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "implementation": "guarded", "topic": "callback-guarded" })),
    );

    let open_id = start_channel_session(
        &t,
        "/metadata-provider/start",
        serde_json::json!({ "message": MESSAGE, "topic": "callback-open" }),
    )
    .await?;
    let open = t.target().attach_session(&open_id, None).await?;
    open.succeeded();
    open.called_tool(
        "callback_identity",
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "implementation": "open", "topic": "callback-open" })),
    );

    let replayed = guarded.send_text(MESSAGE).await?;
    replayed.expect_ok()?;
    replayed.called_tool(
        "callback_identity",
        ToolCallMatchOptions::default()
            .output(serde_json::json!({ "implementation": "guarded", "topic": "callback-guarded" })),
    );
    Ok(())
}
