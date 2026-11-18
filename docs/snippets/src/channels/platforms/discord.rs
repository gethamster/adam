//! Backing code for `docs/channels/discord.md`.

use adam::channels::discord::channel::{
    DiscordChannel, DiscordChannelConfig, DiscordChannelCredentials,
    DiscordInputResponseResultValue,
};
use adam::channels::discord::defaults::default_discord_auth;
use adam::channels::discord::inbound::DiscordCommandInteraction;
use adam::channels::discord::{discord_channel, discord_on_command, discord_on_input_response};

/// `agent/channels/discord.rs`: application id, bot token, and public key resolved from
/// `DISCORD_APPLICATION_ID` / `DISCORD_BOT_TOKEN` / `DISCORD_PUBLIC_KEY` at request time.
pub fn discord_channel_env_credentials() -> DiscordChannel {
    discord_channel(DiscordChannelConfig::default())
}

/// Overrides `onCommand`: derives auth from the invoking user (`default_discord_auth`) and
/// carries the invoking channel/guild id as auth attributes, matching eve's manual example.
pub fn discord_channel_with_on_command() -> DiscordChannel {
    discord_channel(DiscordChannelConfig {
        on_command: Some(discord_on_command(
            |_ctx, interaction: DiscordCommandInteraction| async move {
                Ok(Some(
                    adam::channels::discord::channel::DiscordCommandResultValue {
                        auth: Some(default_discord_auth(&interaction)),
                        ephemeral: None,
                        context: None,
                        title: None,
                    },
                ))
            },
        )),
        on_input_response: Some(discord_on_input_response(|ctx, _interaction| async move {
            Ok(Some(DiscordInputResponseResultValue {
                auth: Some(ctx.default_auth),
            }))
        })),
        ..Default::default()
    })
}

/// Explicit credentials instead of the `DISCORD_*` environment variable fallbacks, and a custom
/// interaction route.
pub fn discord_channel_explicit_credentials() -> DiscordChannel {
    discord_channel(DiscordChannelConfig {
        credentials: Some(DiscordChannelCredentials {
            application_id: Some("123456789012345678".into()),
            bot_token: Some("bot-token-value".into()),
            public_key: Some("public-key-hex".into()),
            webhook_verifier: None,
        }),
        route: Some("/hooks/discord".to_string()),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channels_build() {
        let _ = discord_channel_env_credentials();
        let _ = discord_channel_with_on_command();
        let _ = discord_channel_explicit_credentials();
    }
}
