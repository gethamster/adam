use adam::serde_json::json;
use adam_client::transport::Method;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions, InputResponse,
    ValueMatcher,
};
use adam_protocol::message::StreamEvent;

const MARKER: &str = "authorized-response-oauth-cancel-P6W2";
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

/// Cancel beats a candidate parked on OAuth and a late callback cannot execute.
#[adam::eval(
    description: "Cancel beats a candidate parked on OAuth and a late callback cannot execute."
)]
async fn authorized_response_oauth_cancel(t: EvalContext) -> Result<(), EvalAbort> {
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
                    "oauth-cancel-responder".to_string(),
                )]),
                ..Default::default()
            },
        )
        .await?;
    let required = approval_turn
        .wait_for_event("authorization.required", None)
        .await?;

    let cancel_turn = approval_turn
        .session()
        .start_respond(
            vec![InputResponse {
                option_id: Some("cancel".to_string()),
                request_id: approval.request_id.clone(),
                text: None,
            }],
            SendTurnOptions::default(),
        )
        .await?;
    cancel_turn
        .wait_for_event(
            "approval.settled",
            Some(ValueMatcher::from(json!({
                "outcome": "cancelled",
                "requestId": approval.request_id,
            }))),
        )
        .await?;
    let cancelled = cancel_turn.result().await?;
    cancelled.event(
        EventMatch::new("approval.settled")
            .data(json!({ "outcome": "cancelled", "requestId": approval.request_id }))
            .count(1),
    );
    cancelled.not_event(EventMatch::new("action.result").data(json!({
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
    let callback = t.target().fetch(&callback_path, Method::Get, None).await?;
    if !(200..300).contains(&callback.status) {
        return Err(EvalAbort::failed(format!(
            "Late fixture OAuth callback failed ({}).",
            callback.status
        )));
    }

    let late = cancel_turn
        .session()
        .send_text("Confirm the cancelled action did not execute.")
        .await?;
    late.not_event(EventMatch::new("approval.settled").data(json!({ "outcome": "approved" })));
    late.not_event(EventMatch::new("action.result").data(json!({
        "result": { "kind": "tool-result", "toolName": TOOL_NAME },
        "status": "completed",
    })));
    t.succeeded();
    Ok(())
}
