//! Built-in Discord command auth, dispatch, and event handlers (`defaults.ts`).

use adam_protocol::{
    AssistantStepFinishReason, AuthAttributeValue, AuthAttributes, AuthorizationOutcome,
    JsonObject, JsonValue, SessionAuthContext,
};

use crate::BoxError;
use crate::api::DiscordMessageBody;
use crate::api::split_discord_message_content;
use crate::channel::{
    DiscordChannelEvents, DiscordCommandResult, DiscordCommandResultValue, DiscordContext,
    DiscordInputResponseInteraction,
};
use crate::hitl::render_input_request_components;
use crate::inbound::{DiscordCommandInteraction, DiscordMember, DiscordUser};

/// Builds the default [`SessionAuthContext`] for a Discord command interaction: authenticator
/// `discord-interaction`, guild-scoped issuer/principal id when invoked in a guild (else
/// user-scoped), and `principalType` `service` for bot actors or `user` otherwise. Copies the
/// channel, interaction, user, guild, and member-nick attributes.
pub fn default_discord_auth(interaction: &DiscordCommandInteraction) -> SessionAuthContext {
    discord_auth(
        &interaction.channel_id,
        &interaction.id,
        interaction.guild_id.as_deref(),
        interaction.member.as_ref(),
        &interaction.user,
    )
}

pub(crate) fn default_input_response_auth(
    interaction: &DiscordInputResponseInteraction,
) -> SessionAuthContext {
    match interaction {
        DiscordInputResponseInteraction::Component(value) => discord_auth(
            &value.channel_id,
            &value.id,
            value.guild_id.as_deref(),
            value.member.as_ref(),
            &value.user,
        ),
        DiscordInputResponseInteraction::ModalSubmit(value) => discord_auth(
            &value.channel_id,
            &value.id,
            value.guild_id.as_deref(),
            value.member.as_ref(),
            &value.user,
        ),
    }
}

fn discord_auth(
    channel_id: &str,
    interaction_id: &str,
    guild_id: Option<&str>,
    member: Option<&DiscordMember>,
    user: &DiscordUser,
) -> SessionAuthContext {
    let mut attributes: AuthAttributes = AuthAttributes::new();
    attributes.insert(
        "channel_id".to_string(),
        AuthAttributeValue::One(channel_id.to_string()),
    );
    attributes.insert(
        "interaction_id".to_string(),
        AuthAttributeValue::One(interaction_id.to_string()),
    );
    attributes.insert(
        "user_id".to_string(),
        AuthAttributeValue::One(user.id.clone()),
    );
    attributes.insert(
        "username".to_string(),
        AuthAttributeValue::One(user.username.clone()),
    );
    if let Some(guild_id) = guild_id {
        attributes.insert(
            "guild_id".to_string(),
            AuthAttributeValue::One(guild_id.to_string()),
        );
    }
    if let Some(nick) = member.and_then(|member| member.nick.clone()) {
        attributes.insert("member_nick".to_string(), AuthAttributeValue::One(nick));
    }

    let issuer = match guild_id {
        Some(guild_id) => format!("discord:{guild_id}"),
        None => "discord".to_string(),
    };
    let principal_id = match guild_id {
        Some(guild_id) => format!("discord:{guild_id}:{}", user.id),
        None => format!("discord:{}", user.id),
    };

    SessionAuthContext {
        attributes,
        authenticator: "discord-interaction".to_string(),
        issuer: Some(issuer),
        principal_id,
        principal_type: if user.is_bot { "service" } else { "user" }.to_string(),
        subject: None,
    }
}

/// Default command hook: dispatch with Discord user auth.
pub fn default_on_command(
    _ctx: &DiscordContext,
    interaction: &DiscordCommandInteraction,
) -> Result<DiscordCommandResult, BoxError> {
    Ok(Some(DiscordCommandResultValue {
        auth: Some(default_discord_auth(interaction)),
        ephemeral: None,
        context: None,
        title: None,
    }))
}

/// Built-in Discord event handlers for typing, replies, HITL, and terminal errors.
pub fn default_events() -> DiscordChannelEvents {
    DiscordChannelEvents::default()
        .turn_started(|_event, channel, _ctx| async move {
            channel.channel.discord.start_typing().await;
            Ok(())
        })
        .authorization_completed(|event, channel, _ctx| async move {
            if event.outcome == AuthorizationOutcome::Authorized {
                channel.channel.discord.start_typing().await;
            }
            Ok(())
        })
        .actions_requested(|_event, channel, _ctx| async move {
            channel.channel.discord.start_typing().await;
            Ok(())
        })
        .input_requested(|event, channel, _ctx| async move {
            for request in &event.requests {
                let components = render_input_request_components(request)?;
                let content = split_discord_message_content(&request.prompt)
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| request.prompt.clone());
                let mut body = DiscordMessageBody::text(content);
                body.components = Some(components);
                channel.channel.discord.post(body).await?;
            }
            Ok(())
        })
        .message_completed(|event, channel, _ctx| async move {
            if event.finish_reason == AssistantStepFinishReason::ToolCalls {
                return Ok(());
            }
            let Some(message) = &event.message else {
                return Ok(());
            };
            channel.channel.discord.post(message.clone()).await?;
            Ok(())
        })
        .session_failed(|event, channel| async move {
            let hint = format_error_hint(&event.message, event.details.as_ref());
            let error_id = extract_error_id(event.details.as_ref());
            let mut lines = vec![
                format!("This session could not recover from an error{hint}."),
                String::new(),
                "Start a new command to continue.".to_string(),
            ];
            if let Some(error_id) = error_id {
                lines.push(String::new());
                lines.push(format!("Error id: {error_id}"));
            }
            channel.channel.discord.post(lines.join("\n")).await?;
            Ok(())
        })
        .turn_failed(|event, channel, _ctx| async move {
            let hint = format_error_hint(&event.message, event.details.as_ref());
            let error_id = extract_error_id(event.details.as_ref());
            let mut lines = vec![
                format!("I hit an error while handling your request{hint}."),
                String::new(),
                "Please try again, rephrase, or reach out if it keeps failing.".to_string(),
            ];
            if let Some(error_id) = error_id {
                lines.push(String::new());
                lines.push(format!("Error id: {error_id}"));
            }
            channel.channel.discord.post(lines.join("\n")).await?;
            Ok(())
        })
}

/// Pulls the correlated `errorId` off a failed-event `details` payload (`extractErrorId`).
fn extract_error_id(details: Option<&JsonObject>) -> Option<String> {
    details
        .and_then(|details| details.get("errorId"))
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Formats an "in parentheses" hint summarizing a failed-event payload for user-visible display
/// (`formatErrorHint`). Empty when neither the structured error name nor message is useful.
fn format_error_hint(message: &str, details: Option<&JsonObject>) -> String {
    let name = details
        .and_then(|details| details.get("name"))
        .and_then(JsonValue::as_str)
        .filter(|value| !value.is_empty());
    let trimmed = message.trim();

    match (name, trimmed.is_empty()) {
        (Some(name), false) => format!(" ({name}: {})", truncate_for_display(trimmed, 160)),
        (Some(name), true) => format!(" ({name})"),
        (None, false) => format!(" ({})", truncate_for_display(trimmed, 160)),
        (None, true) => String::new(),
    }
}

fn truncate_for_display(value: &str, max_chars: usize) -> String {
    let chars: Vec<char> = value.chars().collect();
    if chars.len() <= max_chars {
        return value.to_string();
    }
    let truncated: String = chars[..max_chars.saturating_sub(1)].iter().collect();
    format!("{}…", truncated.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inbound::{DiscordMember, DiscordUser};

    fn interaction(guild_id: Option<&str>) -> DiscordCommandInteraction {
        DiscordCommandInteraction {
            application_id: "APP1".to_string(),
            channel_id: "C01".to_string(),
            channel_type: None,
            guild_id: guild_id.map(str::to_string),
            id: "I01".to_string(),
            member: None,
            token: "tok".to_string(),
            user: DiscordUser {
                avatar: None,
                discriminator: None,
                global_name: None,
                id: "U01".to_string(),
                is_bot: false,
                username: "ada".to_string(),
            },
            raw: Default::default(),
            command_id: None,
            command_name: "ask".to_string(),
            options: Vec::new(),
        }
    }

    #[test]
    fn derives_guild_scoped_user_auth() {
        let auth = default_discord_auth(&interaction(Some("G01")));
        assert_eq!(auth.authenticator, "discord-interaction");
        assert_eq!(auth.principal_id, "discord:G01:U01");
        assert_eq!(auth.principal_type, "user");
        assert_eq!(
            auth.attributes.get("channel_id"),
            Some(&AuthAttributeValue::One("C01".to_string()))
        );
        assert_eq!(
            auth.attributes.get("guild_id"),
            Some(&AuthAttributeValue::One("G01".to_string()))
        );
    }

    #[test]
    fn derives_user_scoped_auth_outside_a_guild() {
        let auth = default_discord_auth(&interaction(None));
        assert_eq!(auth.issuer.as_deref(), Some("discord"));
        assert_eq!(auth.principal_id, "discord:U01");
        assert!(!auth.attributes.contains_key("guild_id"));
    }

    #[test]
    fn derives_service_principal_for_bot_users() {
        let mut bot_interaction = interaction(None);
        bot_interaction.user.is_bot = true;
        let auth = default_discord_auth(&bot_interaction);
        assert_eq!(auth.principal_type, "service");
    }

    #[test]
    fn copies_member_nick_into_attributes() {
        let mut with_member = interaction(Some("G01"));
        with_member.member = Some(DiscordMember {
            nick: Some("Ada".to_string()),
            roles: Vec::new(),
            user: with_member.user.clone(),
        });
        let auth = default_discord_auth(&with_member);
        assert_eq!(
            auth.attributes.get("member_nick"),
            Some(&AuthAttributeValue::One("Ada".to_string()))
        );
    }

    #[test]
    fn format_error_hint_prefers_name_and_message() {
        let mut details = JsonObject::new();
        details.insert(
            "name".to_string(),
            JsonValue::String("TimeoutError".to_string()),
        );
        assert_eq!(
            format_error_hint("request timed out", Some(&details)),
            " (TimeoutError: request timed out)"
        );
        assert_eq!(format_error_hint("", Some(&details)), " (TimeoutError)");
        assert_eq!(format_error_hint("plain message", None), " (plain message)");
        assert_eq!(format_error_hint("", None), "");
    }

    #[test]
    fn extract_error_id_reads_a_nonempty_string() {
        let mut details = JsonObject::new();
        details.insert(
            "errorId".to_string(),
            JsonValue::String("err_123".to_string()),
        );
        assert_eq!(extract_error_id(Some(&details)).as_deref(), Some("err_123"));
        assert_eq!(extract_error_id(None), None);
    }
}
