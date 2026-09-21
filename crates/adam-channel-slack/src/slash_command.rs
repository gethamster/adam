//! Slash-command dispatch (`public/channels/slack/slash-command.ts`).

use crate::api::{SlackWorkspaceHandleInput, build_slack_workspace_handle};
use crate::chat_adapter_slack::webhook::SlackSlashCommandPayload;
use crate::slack_channel::{
    SlackChannelConfig, SlackInteractionUser, SlackSlashCommand, SlackSlashCommandContext,
};
use crate::{BoxError, BoxFuture};

/// Detached work scheduled by the route while Slack's webhook is acknowledged immediately.
pub type WaitUntil = std::sync::Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

/// `dispatchSlashCommand(payload, ctx, config)`.
///
/// Slack requires an immediate acknowledgement, so the authored handler runs detached through
/// `wait_until` and its failures are logged, never surfaced to Slack.
pub fn dispatch_slash_command(
    payload: &SlackSlashCommandPayload,
    wait_until: &WaitUntil,
    config: &SlackChannelConfig,
) {
    let command = parse_slash_command_payload(payload);
    let Some(on_slash_command) = config.on_slash_command.clone() else {
        tracing::warn!(
            command = %command.command,
            "Slack slash command ignored because on_slash_command is not configured"
        );
        return;
    };

    let command_ctx = SlackSlashCommandContext {
        slack: build_slack_workspace_handle(SlackWorkspaceHandleInput {
            bot_token: config.credentials.bot_token.clone(),
            installation_team_id: command.team_id.clone(),
            team_id: command.team_id.clone(),
            transport: config.transport.clone(),
        }),
    };
    wait_until(Box::pin(async move {
        if let Err(error) = on_slash_command(command, command_ctx).await {
            tracing::error!(error = %error, "slash command handler failed");
        }
    }));
}

/// `parseSlashCommandPayload(payload)`.
pub fn parse_slash_command_payload(payload: &SlackSlashCommandPayload) -> SlackSlashCommand {
    SlackSlashCommand {
        command: payload.command.clone(),
        text: payload.text.clone(),
        user: SlackInteractionUser {
            id: payload.user_id.clone(),
            username: payload.user_name.clone(),
            name: None,
        },
        team_id: payload.team_id.clone(),
        channel_id: payload.channel_id.clone(),
        channel_name: payload.channel_name.clone(),
        enterprise_id: payload.enterprise_id.clone(),
        is_enterprise_install: payload.is_enterprise_install,
        trigger_id: payload.trigger_id.clone(),
        response_url: payload.response_url.clone(),
    }
}

/// Runs a detached interaction hook, logging any failure under `failure_message`
/// (`dispatchInteractionHook`).
pub fn dispatch_interaction_hook<F>(
    handler: F,
    wait_until: &WaitUntil,
    failure_message: &'static str,
) where
    F: std::future::Future<Output = Result<(), BoxError>> + Send + 'static,
{
    wait_until(Box::pin(async move {
        if let Err(error) = handler.await {
            tracing::error!(error = %error, "{failure_message}");
        }
    }));
}
