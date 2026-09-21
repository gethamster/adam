//! Private (direct-message) delivery of one input request
//! (`public/channels/slack/private-approval-delivery.ts`).

use adam_protocol::{InputRequest, JsonValue};
use serde_json::json;

use crate::BoxError;
use crate::api::SlackHandle;
use crate::hitl::{SlackHitlRoute, render_input_request_post_parts};
use crate::slack_channel::SlackPendingApprovalCard;

/// Posts one input request into the reviewer's IM conversation with the bot.
///
/// A permalink back to the triggering message lands first (so the reviewer has context), then the
/// approval details, then the interactive controls. If any step fails, every message already
/// posted is deleted so the reviewer is never left with a half-delivered approval.
pub async fn deliver_private_input_request(
    preview_message_ts: &str,
    request: &InputRequest,
    reviewer: &str,
    slack: &SlackHandle,
) -> Result<SlackPendingApprovalCard, BoxError> {
    let open = slack
        .request("conversations.open", json!({ "users": reviewer }))
        .await?;
    let message_channel_id = if open.is_ok() {
        open.get("channel")
            .and_then(JsonValue::as_object)
            .and_then(|channel| channel.get("id"))
            .and_then(JsonValue::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
    } else {
        None
    };
    let Some(message_channel_id) = message_channel_id else {
        return Err(format!(
            "Slack conversations.open failed: {}",
            open.error_or_unknown()
        )
        .into());
    };

    let route = SlackHitlRoute {
        channel_id: slack.channel_id().to_string(),
        thread_ts: slack.thread_ts(),
    };
    let parts = render_input_request_post_parts(request, Some(&route));
    let mut posted_message_ids: Vec<String> = Vec::new();

    let delivery = async {
        if let Some(permalink) = resolve_message_permalink(slack, preview_message_ts).await? {
            posted_message_ids.push(
                post_message(
                    slack,
                    json!({
                        "channel": message_channel_id,
                        "markdown_text": permalink,
                        "unfurl_links": true,
                        "unfurl_media": false,
                    }),
                )
                .await?,
            );
        }
        if let Some(details) = &parts.details {
            posted_message_ids.push(
                post_message(
                    slack,
                    json!({
                        "blocks": details.blocks,
                        "channel": message_channel_id,
                        "text": details.text,
                        "unfurl_links": false,
                        "unfurl_media": false,
                    }),
                )
                .await?,
            );
        }
        let message_ts = post_message(
            slack,
            json!({
                "blocks": parts.controls.blocks,
                "channel": message_channel_id,
                "text": parts.controls.text,
                "unfurl_links": false,
                "unfurl_media": false,
            }),
        )
        .await?;
        Ok::<String, BoxError>(message_ts)
    }
    .await;

    match delivery {
        Ok(message_ts) => Ok(SlackPendingApprovalCard {
            message_blocks: parts.controls.blocks,
            message_channel_id: Some(message_channel_id),
            message_ts,
        }),
        Err(error) => {
            for ts in posted_message_ids {
                if let Err(cleanup_error) = slack
                    .request(
                        "chat.delete",
                        json!({ "channel": message_channel_id, "ts": ts }),
                    )
                    .await
                {
                    tracing::error!(
                        channel_id = %message_channel_id,
                        message_ts = %ts,
                        error = %cleanup_error,
                        "failed to roll back partial private approval delivery"
                    );
                }
            }
            Err(error)
        }
    }
}

async fn resolve_message_permalink(
    slack: &SlackHandle,
    message_ts: &str,
) -> Result<Option<String>, BoxError> {
    if slack.channel_id().is_empty() || message_ts.is_empty() {
        return Ok(None);
    }
    let response = slack
        .request(
            "chat.getPermalink",
            json!({ "channel": slack.channel_id(), "message_ts": message_ts }),
        )
        .await?;
    Ok(response
        .is_ok()
        .then(|| response.string("permalink").map(str::to_string))
        .flatten())
}

async fn post_message(slack: &SlackHandle, body: JsonValue) -> Result<String, BoxError> {
    let response = slack.request("chat.postMessage", body).await?;
    match response.ts().filter(|ts| !ts.is_empty()) {
        Some(ts) if response.is_ok() => Ok(ts.to_string()),
        _ => Err(format!(
            "Slack chat.postMessage failed: {}",
            response.error_or_unknown()
        )
        .into()),
    }
}
