//! Final Slack replies: retry only acknowledged payload refusals, with caller-owned content.
use std::error::Error;
use std::sync::Arc;

use adam_channel::adapter::ChannelBoundaryError;
use adam_protocol::{AssistantStepFinishReason, DeliverPayload, MessageCompletedData};

use crate::BoxError;
use crate::api::{SlackPostInput, SlackUploadFilesOptions};
use crate::card::FileUpload;
use crate::chat_adapter_slack::api::SlackApiError;
use crate::limits::{SLACK_MARKDOWN_TEXT_MAX_LENGTH, js_length, truncate_message_text};
use crate::slack_channel::{SlackChannelContext, SlackEventContext, SlackEventHandler};

const LONG_RESPONSE_FILENAME: &str = "eve-response.md";
const LONG_RESPONSE_NOTICE: &str = "Here's a snippet with the full response.";
const REFUSED_PAYLOAD_ERRORS: &[&str] = &[
    "invalid_blocks",
    "invalid_blocks_format",
    "msg_blocks_too_long",
    "msg_blocks_too_many",
    "msg_too_long",
];

/// Content supplied by the renderer. Fallbacks never recover the original event's answer.
#[derive(Clone, Debug)]
pub enum SlackCompletedReply {
    /// The full Markdown reply, unchanged if uploaded as a snippet.
    Markdown(String),
    /// Try the supplied Block Kit payload before falling back to its Markdown.
    Blocks {
        /// Full caller-owned reply used for every fallback.
        markdown: String,
        /// Initial Block Kit payload.
        blocks: Vec<serde_json::Value>,
        /// Notification text; defaults to truncated Markdown.
        text: Option<String>,
    },
}

impl From<String> for SlackCompletedReply {
    fn from(markdown: String) -> Self {
        Self::Markdown(markdown)
    }
}
impl From<&str> for SlackCompletedReply {
    fn from(markdown: &str) -> Self {
        Self::Markdown(markdown.to_string())
    }
}
impl From<&String> for SlackCompletedReply {
    fn from(markdown: &String) -> Self {
        Self::Markdown(markdown.clone())
    }
}

/// Tries supplied blocks, native Markdown, then an unchanged Markdown snippet. Only Slack's
/// known payload refusals permit another message; unknown outcomes return without a resend.
/// Snippet upload requires files:write and an anchored thread.
pub async fn post_completed_slack_reply(
    channel: &SlackChannelContext,
    reply: impl Into<SlackCompletedReply>,
) -> Result<(), BoxError> {
    deliver_completed_slack_reply(channel, reply.into(), None).await
}

pub(crate) async fn deliver_completed_slack_reply(
    channel: &SlackChannelContext,
    reply: SlackCompletedReply,
    turn_id: Option<&str>,
) -> Result<(), BoxError> {
    let (markdown, blocks, text) = match reply {
        SlackCompletedReply::Markdown(markdown) => (markdown, None, None),
        SlackCompletedReply::Blocks {
            markdown,
            blocks,
            text,
        } => (markdown, Some(blocks), text),
    };
    let mut slack_error = None;
    if let Some(blocks) = blocks {
        match channel
            .thread
            .post(SlackPostInput::blocks(
                blocks,
                Some(text.unwrap_or_else(|| truncate_message_text(&markdown))),
            ))
            .await
        {
            Ok(_) => return Ok(()),
            Err(error) => match refused_payload_error(error.as_ref()) {
                Some(code) => slack_error = Some(code),
                None => return Err(error),
            },
        }
    }
    if js_length(&markdown) <= SLACK_MARKDOWN_TEXT_MAX_LENGTH {
        if let Some(code) = slack_error {
            tracing::warn!(
                fallback = "inline",
                slack_error = code,
                turn_id,
                "Slack refused the final reply; delivering it with a fallback"
            );
        }
        match channel.thread.post(markdown.clone()).await {
            Ok(_) => return Ok(()),
            Err(error) => match refused_payload_error(error.as_ref()) {
                Some(code) => slack_error = Some(code),
                None => return Err(error),
            },
        }
    }
    if let Some(code) = slack_error {
        tracing::warn!(
            fallback = "snippet",
            slack_error = code,
            turn_id,
            "Slack refused the final reply; delivering it with a fallback"
        );
    }
    upload_reply_snippet(channel, &markdown).await
}

async fn upload_reply_snippet(
    channel: &SlackChannelContext,
    message: &str,
) -> Result<(), BoxError> {
    let file = FileUpload {
        data: message.as_bytes().to_vec(),
        filename: LONG_RESPONSE_FILENAME.into(),
        mime_type: Some("text/markdown".into()),
    };
    let has_thread = !channel.slack.thread_ts().is_empty();
    if !has_thread {
        let anchor = channel
            .thread
            .post(LONG_RESPONSE_NOTICE.to_string())
            .await?;
        if anchor.id.is_empty() || channel.slack.thread_ts().is_empty() {
            return Err(
                "Slack did not return a thread timestamp for the long response notice.".into(),
            );
        }
    }
    channel
        .slack
        .upload_files(
            &[file],
            Some(&SlackUploadFilesOptions {
                initial_comment: has_thread.then(|| LONG_RESPONSE_NOTICE.to_string()),
                snippet_type: Some("markdown".into()),
                ..Default::default()
            }),
        )
        .await?;
    Ok(())
}

/// Only a native Slack response can acknowledge that no message was posted. Error text,
/// including a transport error that happens to mention a refusal code, grants no retry.
fn refused_payload_error(error: &(dyn Error + 'static)) -> Option<&'static str> {
    let mut current = Some(error);
    for _ in 0..5 {
        let error = current?;
        // assert_slack_ok returns Box<SlackApiError>, which `?` can retain as the
        // concrete error inside BoxError. Both native shapes carry Slack's response.
        let slack = error
            .downcast_ref::<SlackApiError>()
            .or_else(|| error.downcast_ref::<Box<SlackApiError>>().map(Box::as_ref));
        if let Some(error) = slack
            && let Some(code) = error
                .response
                .as_ref()
                .and_then(|response| response.error())
            && let Some(known) = REFUSED_PAYLOAD_ERRORS.iter().find(|known| **known == code)
        {
            return Some(known);
        }
        current = error.source();
    }
    None
}

pub(crate) fn with_final_reply_delivery(
    render: SlackEventHandler<MessageCompletedData>,
) -> SlackEventHandler<MessageCompletedData> {
    Arc::new(move |event, channel, ctx| {
        let render = render.clone();
        Box::pin(async move {
            let final_reply = event.finish_reason != AssistantStepFinishReason::ToolCalls
                && event
                    .message
                    .as_deref()
                    .is_some_and(|message| !message.is_empty());
            let turn_id = event.turn_id.clone();
            match render(event, channel.clone(), ctx).await {
                Err(error) if final_reply => {
                    // Preserve trusted execution-control failures; this wrapper owns delivery.
                    let is_boundary = {
                        let mut cause: Option<&(dyn Error + 'static)> = Some(error.as_ref());
                        let mut found = false;
                        while let Some(current) = cause {
                            if current.is::<ChannelBoundaryError>() {
                                found = true;
                                break;
                            }
                            cause = current.source();
                        }
                        found
                    };
                    if is_boundary {
                        return Err(error);
                    }
                    report_undelivered_reply(
                        &channel,
                        &turn_id,
                        refused_payload_error(error.as_ref()),
                    )
                    .await;
                    Ok(())
                }
                result => result,
            }
        })
    })
}

async fn report_undelivered_reply(
    channel: &SlackEventContext,
    turn_id: &str,
    slack_error: Option<&'static str>,
) {
    let error_id = uuid::Uuid::new_v4().to_string();
    // Renderer errors and Slack responses can echo the answer. Log safe classification only.
    tracing::error!(
        error_id,
        turn_id,
        slack_error,
        "final reply was not delivered to Slack"
    );
    channel
        .channel
        .update_state(|state| state.undelivered_reply_error_id = Some(error_id.clone()));
    let notice = format!(
        "I finished, but couldn't deliver my answer in Slack (error id `{error_id}`). Please ask me to resend it."
    );
    if channel.channel.thread.post(notice).await.is_err() {
        tracing::error!(error_id, turn_id, "undelivered reply notice failed");
    }
}

pub(crate) fn with_undelivered_reply_note(
    channel: &SlackChannelContext,
    payload: DeliverPayload,
) -> DeliverPayload {
    if payload.message.is_none() {
        return payload;
    }
    let mut error_id = None;
    channel.update_state(|state| error_id = state.undelivered_reply_error_id.take());
    let Some(error_id) = error_id else {
        return payload;
    };
    let note = format!(
        "Your previous reply was not delivered to Slack (error id {error_id}). The user has not seen it. Do not assume they read it; send the answer again if they ask for it."
    );
    let mut context = vec![note];
    context.extend(payload.context.clone().unwrap_or_default());
    DeliverPayload {
        context: Some(context),
        ..payload
    }
}
