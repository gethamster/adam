//! Private sign-in controls target the original native Slack thread and held turn.

use adam_protocol::{CancelTurnResult, JsonObject, JsonValue};
use serde::{Deserialize, Serialize};

use crate::api::slack_continuation_token;
use crate::interactions::InteractionRouteContext;

pub(crate) const ACTION_ID: &str = "eve_sign_in:cancel";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Target {
    pub channel_id: String,
    pub thread_ts: String,
    pub turn_id: String,
}

fn parse_target(value: Option<&str>) -> Option<Target> {
    let value: JsonValue = serde_json::from_str(value?).ok()?;
    // Code-channel addresses have no owner in the native Slack adapter.
    if value.get("codeChannel").is_some_and(|value| value != &JsonValue::Bool(false)) {
        return None;
    }
    let target: Target = serde_json::from_value(value).ok()?;
    (!target.channel_id.is_empty() && !target.thread_ts.is_empty() && !target.turn_id.is_empty())
        .then_some(target)
}

/// Consumes reserved controls before generic actions require outer message/thread metadata.
pub(crate) fn dispatch(
    raw: &JsonObject,
    ctx: &InteractionRouteContext,
) -> bool {
    let Some(action) = raw
        .get("actions")
        .and_then(JsonValue::as_array)
        .and_then(|actions| actions.iter().find(|action| action["action_id"] == ACTION_ID))
    else {
        return false;
    };
    let Some(target) = parse_target(action.get("value").and_then(JsonValue::as_str)) else {
        return true;
    };
    let response_url = raw.get("response_url").and_then(JsonValue::as_str).map(str::to_owned);
    let from = ctx.from.clone();
    (ctx.wait_until)(Box::pin(async move {
        let result = match from(&slack_continuation_token(&target.channel_id, &target.thread_ts)) {
            Ok(source) => source.cancel(Some(target.turn_id)).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(CancelTurnResult::Accepted { .. } | CancelTurnResult::NoActiveTurn) => {}
            Err(error) if adam_channel::inactive_prompt::is_unanswerable_response_error(error.as_ref()) => {}
            Err(_) => {
                tracing::error!("sign-in cancel delivery failed");
                return;
            }
        }
        let Some(response_url) = response_url else { return };
        remove_prompt(&response_url).await;
    }));
    true
}

async fn remove_prompt(response_url: &str) {
    // A response URL is an opaque private capability. Neither URL userinfo nor the Slack
    // API client's default headers may introduce Authorization on this separate operation.
    let Ok(url) = url::Url::parse(response_url) else {
        tracing::warn!("invalid private sign-in response URL");
        return;
    };
    if !matches!(url.scheme(), "https" | "http") || !url.username().is_empty() || url.password().is_some() {
        tracing::warn!("invalid private sign-in response URL");
        return;
    }
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build() else {
        tracing::warn!("failed to remove the cancelled sign-in prompt");
        return;
    };
    // The fixed JSON request is bounded; no response body or capability is read into logs.
    match client.post(url)
            .json(&serde_json::json!({"delete_original": true}))
            .send().await {
            Ok(response) if response.status().is_success() => {}
            Ok(response) => tracing::warn!(status = response.status().as_u16(), "Slack refused to remove the cancelled sign-in prompt"),
            Err(_) => tracing::warn!("failed to remove the cancelled sign-in prompt"),
    }
}
