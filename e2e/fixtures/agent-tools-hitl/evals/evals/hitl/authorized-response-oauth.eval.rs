use adam::serde_json::json;
use adam_client::transport::Method;
use adam_client::types::SendTurnOptions;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, EventMatch, InputRequestMatchOptions, InputResponse,
    ValueMatcher,
};
use adam_protocol::message::StreamEvent;

const MARKER: &str = "authorized-response-oauth-e2e-R8N5";
const TOOL_NAME: &str = "oauth-authorized-gate";

fn event_json(event: &StreamEvent) -> adam::JsonValue {
    adam::serde_json::to_value(event).unwrap_or(adam::JsonValue::Null)
}

/// The `authorization.url` (and `candidateId`) carried by an `authorization.required` event.
fn challenge_url(event: &StreamEvent) -> Option<(String, adam::JsonValue)> {
    let value = event_json(event);
    let url = value
        .get("data")?
        .get("authorization")?
        .get("url")?
        .as_str()?
        .to_string();
    let candidate_id = value.get("data")?.get("candidateId")?.clone();
    Some((url, candidate_id))
}

/// The path (plus query) a callback URL resolves to against this eval's own target, or `None`
/// when it targets a different origin.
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

/// Approval response policy parks for fake OAuth, resumes, and settles.
#[adam::eval(description: "Approval response policy parks for fake OAuth, resumes, and settles.")]
async fn authorized_response_oauth(t: EvalContext) -> Result<(), EvalAbort> {
    let parked = t
        .send_text(&format!("Call the `{TOOL_NAME}` tool with marker \"{MARKER}\"."))
        .await?;
    let session = parked.session.clone();
    let approval = session.require_input_request(InputRequestMatchOptions {
        display: Some(ValueMatcher::from(json!("confirmation"))),
        tool_name: Some(TOOL_NAME.to_string()),
        ..Default::default()
    })?;
    let approval_turn = session
        .start_respond(
            vec![InputResponse {
                option_id: Some("approve".to_string()),
                request_id: approval.request_id.clone(),
                text: None,
            }],
            SendTurnOptions::default(),
        )
        .await?;

    let required = approval_turn
        .wait_for_event("authorization.required", None)
        .await?;
    let Some((challenge_url_str, candidate_id)) = challenge_url(&required) else {
        return Err(EvalAbort::failed("Expected a fake OAuth authorization URL."));
    };
    let Some(callback_path) = same_origin_path(t.target().url(), &challenge_url_str) else {
        return Err(EvalAbort::failed(
            "Fixture OAuth callback targeted an unexpected origin.",
        ));
    };

    let callback = t.target().fetch(&callback_path, Method::Get, None).await?;
    if !(200..300).contains(&callback.status) {
        return Err(EvalAbort::failed(format!(
            "Fixture OAuth callback failed ({}).",
            callback.status
        )));
    }

    let resumed = approval_turn.result().await?;
    resumed.event(
        EventMatch::new("approval.candidate")
            .data(json!({ "outcome": "pending", "requestId": approval.request_id }))
            .count(1),
    );
    resumed.event(EventMatch::new("authorization.required").count(1));
    resumed.expect_ok()?;
    resumed.event(
        EventMatch::new("authorization.completed")
            .data(json!({ "candidateId": candidate_id, "outcome": "authorized" }))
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
