//! Backing code for `docs/channels/teams.md`.

use std::sync::Arc;

use adam::channels::teams::attachments::{TeamsAllowedHosts, TeamsFilesConfig};
use adam::channels::teams::defaults::default_teams_auth;
use adam::channels::teams::inbound::{TeamsConversationScope, TeamsMessageOrInvokeActivity};
use adam::channels::teams::teams_channel::{
    TeamsChannel, TeamsChannelConfig, TeamsChannelCredentials, TeamsInboundResultValue,
};

/// `agent/channels/teams.rs`: app id, password, and tenant id resolved from `MICROSOFT_APP_ID` /
/// `MICROSOFT_APP_PASSWORD` / `MICROSOFT_TENANT_ID` at request time.
pub fn teams_channel_env_credentials() -> TeamsChannel {
    adam::channels::teams::teams_channel::teams_channel(TeamsChannelConfig::default())
}

/// Explicit credentials and a custom mount path instead of the default `/eve/v1/teams`.
pub fn teams_channel_explicit_credentials() -> TeamsChannel {
    adam::channels::teams::teams_channel::teams_channel(TeamsChannelConfig {
        credentials: Some(TeamsChannelCredentials {
            app_id: Some("app-id".into()),
            app_password: Some("app-password".into()),
            tenant_id: Some("tenant-id".into()),
            token_provider: None,
            webhook_verifier: None,
        }),
        route: Some("/api/teams/activity".to_string()),
        ..Default::default()
    })
}

/// Continues active threads without requiring another mention, using `isSubscribed()`, mirroring
/// eve's `onMessage` example.
pub fn teams_channel_continue_without_mention() -> TeamsChannel {
    adam::channels::teams::teams_channel::teams_channel(TeamsChannelConfig {
        on_message: Some(Arc::new(|ctx, message| {
            Box::pin(async move {
                if message.from.role.as_deref() == Some("bot")
                    || message.from.id == message.recipient.id
                {
                    return Ok(None);
                }
                let is_direct_message = message.scope == TeamsConversationScope::Personal;
                let dispatch = is_direct_message
                    || message.is_bot_mentioned
                    || ctx.is_subscribed().await.unwrap_or(false);
                Ok(dispatch.then(|| TeamsInboundResultValue {
                    auth: Some(default_teams_auth(&TeamsMessageOrInvokeActivity::Message(
                        message.clone(),
                    ))),
                    context: None,
                    title: None,
                }))
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        ..Default::default()
    })
}

/// Opts in to inbound file downloads, restricted to Bot Connector hosts plus one SharePoint host.
pub fn teams_channel_with_attachments() -> TeamsChannel {
    adam::channels::teams::teams_channel::teams_channel(TeamsChannelConfig {
        files: Some(TeamsFilesConfig {
            enabled: Some(true),
            allowed_hosts: Some(TeamsAllowedHosts::List(vec![
                "smba.trafficmanager.net".to_string(),
                "contoso.sharepoint.com".to_string(),
            ])),
            upload_policy: None,
        }),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = teams_channel_env_credentials();
        let _ = teams_channel_explicit_credentials();
        let _ = teams_channel_continue_without_mention();
        let _ = teams_channel_with_attachments();
    }
}
