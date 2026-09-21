use adam::serde_json::json;
use adam_client::transport::Method;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions, InputResponse,
    ValueMatcher,
};
use adam_protocol::message::StreamEvent;

const MARKER: &str = "authorized-response-oauth-nonblocking-K3T9";
const TOOL_NAME: &str = "oauth-authorized-gate";

fn event_json(event: &StreamEvent) -> adam::JsonValue {
    adam::serde_json::to_value(event).unwrap_or(adam::JsonValue::Null)
}

fn challenge_url(event: &StreamEvent) -> Option<String> {
    event_json(event)
        .get("data")?
        .get("authorization")?
        .get("url")?
        .as_str()
        .map(str::to_string)
}

fn same_origin_path(target_url: &str, callback_url: &str) -> Option<String> {
    let target = url::Url::parse(target_url).ok()?;
    let callback = url::Url::parse(callback_url).ok()?;
    if target.origin() != callback.origin() {
        return None;
    }
    Some(match callback.query() {
        Some(query) => format!("{}?{}", callback.path(), query),
        None => callback.path().to_string(),
    })
}

/// A message runs while candidate OAuth stays open, then OAuth settles the approval.
#[adam::eval(
    description: "A message runs while candidate OAuth stays open, then OAuth settles the approval."
)]
async fn authorized_response_oauth_nonblocking(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!("Call the `{TOOL_NAME}` tool with marker \"{MARKER}\"."))
        .await?;
    let conversation = parked.session.clone();
    let approval = conversation.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;
    let approval_turn = conversation
        .start_respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: approval.request_id.clone(),
                text: None,
            }],
            SendTurnOptions {
                headers: Some(vec![(
                    "x-eve-fixture-user".to_string(),
                    "oauth-nonblocking-responder".to_string(),
                )]),
                ..Default::default()
            },
        )
        .await?;
    let required = approval_turn
        .wait_for_event("authorization.required", None)
        .await?;

    let message = approval_turn
        .session()
        .send_text("Do not call tools. Reply with exactly CANDIDATE-OAUTH-OPEN-OK.")
        .await?;
    message.expect_ok()?;
    message.message_includes("CANDIDATE-OAUTH-OPEN-OK");
    message.not_event(EventMatch::new("approval.settled"));
    message.not_event(EventMatch::new("action.result").data(json!({
        "result": { "kind": "tool-result", "toolName": TOOL_NAME },
        "status": "completed",
    })));

    let Some(challenge_url_str) = challenge_url(&required) else {
        return Err(EvalAbort::failed("Expected candidate OAuth URL."));
    };
    let Some(callback_path) = same_origin_path(t.target().url(), &challenge_url_str) else {
        return Err(EvalAbort::failed(
            "Fixture OAuth callback targeted an unexpected origin.",
        ));
    };
    let callback_turn = t.target().watch_turn(
        approval_turn.session_id(),
        Some(conversation.client_state().stream_index),
    )?;
    t.sleep(Some(250)).await?;
    let callback = t.target().fetch(&callback_path, Method::Get, None).await?;
    if !(200..300).contains(&callback.status) {
        return Err(EvalAbort::failed(format!(
            "Fixture OAuth callback failed ({}).",
            callback.status
        )));
    }
    let resumed = callback_turn.result().await?;
    resumed.event(
        EventMatch::new("authorization.completed")
            .data(json!({ "outcome": "authorized" }))
            .count(1),
    );
    resumed.event(
        EventMatch::new("approval.settled")
            .data(json!({ "outcome": "approved", "requestId": approval.request_id }))
            .count(1),
    );
    resumed.event(
        EventMatch::new("action.result")
            .data(json!({
                "result": {
                    "kind": "tool-result",
                    "toolName": TOOL_NAME,
                    "output": { "executed": true, "marker": MARKER },
                },
                "status": "completed",
            }))
            .count(1),
    );
    t.succeeded();
    Ok(())
}
