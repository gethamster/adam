//! Catalog/scaffold entry point composed through the existing native Chat channel.
use crate::{GitLabAdapter, GitLabAdapterConfig, GitLabError};
use adam_channel::compiled_channel::Channel;
use adam_chat_adapter::{ChatAdapter, MemoryState};
use std::sync::Arc;

/// The ordinary Chat bridge remains available to callers that customize state or handlers.
/// The generated channel uses the same bridge and buffered delivery behavior.
pub fn gitlab_bridge(
    config: GitLabAdapterConfig,
) -> Result<adam_channel_chat::ChatSdkChannelBridge, GitLabError> {
    let adapter = Arc::new(GitLabAdapter::new(config)?);
    let config = adam_channel_chat::ChatSdkChannelConfig::new(
        adapter.user_name(),
        Arc::new(MemoryState::new()),
    )
    .adapter("gitlab", adapter);
    Ok(adam_channel_chat::chat_channel(config))
}

pub fn gitlab_channel(config: GitLabAdapterConfig) -> Result<Channel, GitLabError> {
    let bridge = gitlab_bridge(config)?;
    bridge.bot.on_new_mention(forward);
    bridge.bot.on_subscribed_message(forward);
    Ok(bridge.channel)
}

async fn forward(
    thread: adam_chat_adapter::Thread,
    message: adam_chat_adapter::Message,
) -> Result<(), adam_chat_adapter::BoxError> {
    let options = adam_channel_chat::ChatSdkSendOptions {
        idempotency_key: Some(format!("gitlab:{}:{}", thread.id, message.id)),
        auth: None,
        callback: None,
        context: None,
        mode: None,
        thread: thread.to_json(),
        title: None,
        turn_policy: None,
        task_delivery_policy: None,
    };
    adam_channel_chat::ChatSdkChannelBridge::send_from_webhook(
        adam_channel_chat::message_to_user_content(&message),
        options,
    )
    .await?;
    thread.subscribe_owned().await?;
    Ok(())
}
