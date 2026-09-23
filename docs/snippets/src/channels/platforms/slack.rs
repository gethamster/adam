//! Backing code for `docs/channels/slack.md`.

use std::collections::HashSet;
use std::sync::Arc;

use adam::channels::slack::defaults::default_slack_auth;
use adam::channels::slack::slack_channel::{
    SlackChannel, SlackChannelConfig, SlackChannelCredentials, SlackContext, SlackMentionOutcome,
};
use adam::channels::slack::thread::{LoadThreadContextMessagesOptions, ThreadContextSince};
use adam_protocol::TurnPolicy;

/// `agent/channels/slack.rs`: bot token and signing secret resolved from `SLACK_BOT_TOKEN` /
/// `SLACK_SIGNING_SECRET` at request time (both fields left `None`).
pub fn slack_channel_env_credentials() -> SlackChannel {
    adam::channels::slack::slack_channel::slack_channel(SlackChannelConfig::default())
}

/// Mounts the channel somewhere other than the default `/eve/v1/slack`.
pub fn slack_channel_custom_route() -> SlackChannel {
    adam::channels::slack::slack_channel::slack_channel(SlackChannelConfig {
        route: Some("/hooks/slack".to_string()),
        ..Default::default()
    })
}

/// Restricts who can invoke the agent. A valid Slack signature only proves Slack sent the
/// event; it says nothing about which channel or person should be trusted, especially once the
/// app is installed in a shared Slack Connect channel. Both `on_app_mention` and
/// `on_direct_message` must be overridden together, or the default DM behavior stays open.
pub fn slack_channel_with_allowlist() -> SlackChannel {
    let allowed_conversations: Arc<HashSet<String>> =
        Arc::new(["C01234567", "D01234567"].map(str::to_string).into());
    let allowed_users: Arc<HashSet<String>> = Arc::new(["U01234567"].map(str::to_string).into());

    let conversations = allowed_conversations.clone();
    let users = allowed_users.clone();
    let on_app_mention = Arc::new(
        move |ctx, message: adam::channels::slack::inbound::SlackMessage| {
            let conversations = conversations.clone();
            let users = users.clone();
            Box::pin(async move { gate(&ctx, &message, &conversations, &users) })
                as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        },
    );

    let conversations = allowed_conversations.clone();
    let users = allowed_users.clone();
    let on_direct_message = Arc::new(
        move |ctx, message: adam::channels::slack::inbound::SlackMessage| {
            let conversations = conversations.clone();
            let users = users.clone();
            Box::pin(async move { gate(&ctx, &message, &conversations, &users) })
                as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        },
    );

    adam::channels::slack::slack_channel::slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials::default(),
        on_app_mention: Some(on_app_mention),
        on_direct_message: Some(on_direct_message),
        ..Default::default()
    })
}

fn gate(
    ctx: &adam::channels::slack::slack_channel::SlackInboundMessageContext,
    message: &adam::channels::slack::inbound::SlackMessage,
    allowed_conversations: &HashSet<String>,
    allowed_users: &HashSet<String>,
) -> Result<Option<SlackMentionOutcome>, adam::channels::slack::BoxError> {
    let user_id = message
        .author
        .as_ref()
        .map(|author| author.user_id.as_str());
    let is_allowed_user = user_id.is_some_and(|id| allowed_users.contains(id));
    if !is_allowed_user || !allowed_conversations.contains(ctx.slack.channel_id()) {
        return Ok(None);
    }
    let slack_ctx = SlackContext {
        thread: ctx.thread.clone(),
        slack: ctx.slack.clone(),
    };
    Ok(
        default_slack_auth(message, &slack_ctx).map(|auth| SlackMentionOutcome {
            auth: Some(auth),
            context: Vec::new(),
            title: None,
        }),
    )
}

/// Loads earlier thread replies on every mention, but only what's new since this installed
/// agent's last reply, so repeated mentions stay incremental.
pub fn slack_channel_thread_context() -> SlackChannel {
    adam::channels::slack::slack_channel::slack_channel(SlackChannelConfig {
        thread_context: Some(LoadThreadContextMessagesOptions {
            since: Some(ThreadContextSince::LastAgentReply),
        }),
        ..Default::default()
    })
}

/// Every active turn finishes before Slack starts the next accepted message, instead of the
/// default steering behavior.
pub fn slack_channel_queue_turn_policy() -> SlackChannel {
    adam::channels::slack::slack_channel::slack_channel(SlackChannelConfig {
        turn_policy: Some(TurnPolicy::Queue),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = slack_channel_env_credentials();
        let _ = slack_channel_custom_route();
        let _ = slack_channel_with_allowlist();
        let _ = slack_channel_thread_context();
        let _ = slack_channel_queue_turn_policy();
    }
}
