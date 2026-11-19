//! Private sign-in controls target the original native Slack thread and held turn.

use adam_protocol::{CancelTurnResult, JsonObject, JsonValue};
use serde::{Deserialize, Serialize};

use crate::api::slack_continuation_token;
use crate::interactions::InteractionRouteContext;

pub(crate) const ACTION_ID: &str = "eve_sign_in:cancel";
// Admission bounds for this private control; existing Slack identifiers are much shorter.
const MAX_TARGET_BYTES: usize = 1024;
const MAX_CHANNEL_BYTES: usize = 256;
const MAX_THREAD_BYTES: usize = 64;
const MAX_TURN_BYTES: usize = 256;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Target {
    pub channel_id: String,
    pub thread_ts: String,
    pub turn_id: String,
}

impl Target {
    pub(crate) fn is_valid(&self) -> bool {
        fn component(value: &str, max_bytes: usize) -> bool {
            !value.is_empty()
                && value.len() <= max_bytes
                && !value
                    .chars()
                    .any(|ch| ch == ':' || ch.is_control() || ch.is_whitespace())
        }
        component(&self.channel_id, MAX_CHANNEL_BYTES)
            && component(&self.thread_ts, MAX_THREAD_BYTES)
            && component(&self.turn_id, MAX_TURN_BYTES)
    }
}

fn parse_target(value: Option<&str>) -> Option<Target> {
    let encoded = value?;
    if encoded.len() > MAX_TARGET_BYTES {
        return None;
    }
    let value: JsonValue = serde_json::from_str(encoded).ok()?;
    // Code-channel addresses have no owner in the native Slack adapter.
    if value
        .get("codeChannel")
        .is_some_and(|value| value != &JsonValue::Bool(false))
    {
        return None;
    }
    let target: Target = serde_json::from_value(value).ok()?;
    target.is_valid().then_some(target)
}

/// Consumes reserved controls before generic actions require outer message/thread metadata.
pub(crate) fn dispatch(raw: &JsonObject, ctx: &InteractionRouteContext) -> bool {
    let Some(action) = raw
        .get("actions")
        .and_then(JsonValue::as_array)
        .and_then(|actions| {
            actions
                .iter()
                .find(|action| action["action_id"] == ACTION_ID)
        })
    else {
        return false;
    };
    let Some(target) = parse_target(action.get("value").and_then(JsonValue::as_str)) else {
        return true;
    };
    let response_url = raw
        .get("response_url")
        .and_then(JsonValue::as_str)
        .map(str::to_owned);
    let from = ctx.from.clone();
    (ctx.wait_until)(Box::pin(async move {
        let result = match from(&slack_continuation_token(
            &target.channel_id,
            &target.thread_ts,
        )) {
            Ok(source) => source.cancel(Some(target.turn_id)).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(CancelTurnResult::Accepted { .. } | CancelTurnResult::NoActiveTurn) => {}
            Err(error)
                if adam_channel::inactive_prompt::is_unanswerable_response_error(
                    error.as_ref(),
                ) => {}
            Err(_) => {
                tracing::error!("sign-in cancel delivery failed");
                return;
            }
        }
        let Some(response_url) = response_url else {
            return;
        };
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
    if !matches!(url.scheme(), "https" | "http")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        tracing::warn!("invalid private sign-in response URL");
        return;
    }
    let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
    else {
        tracing::warn!("failed to remove the cancelled sign-in prompt");
        return;
    };
    // The fixed JSON request is bounded; no response body or capability is read into logs.
    match client
        .post(url)
        .json(&serde_json::json!({"delete_original": true}))
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => {}
        Ok(response) => tracing::warn!(
            status = response.status().as_u16(),
            "Slack refused to remove the cancelled sign-in prompt"
        ),
        Err(_) => tracing::warn!("failed to remove the cancelled sign-in prompt"),
    }
}
