//! Discord's own REST API (eve `setup/integrations/discord/api.ts`).
//!
//! The only integration that talks to the provider directly during setup:
//! validating the bot token, registering the global slash command, and
//! pointing HTTP Interactions at the agent. eve points the interactions
//! endpoint at a Vercel Connect trigger URL; adam points it at the deployed
//! agent's own Discord route, because there is no Connect trigger in between.

use serde::Deserialize;

use crate::{SetupError, SetupResult};

/// Discord's versioned API base.
pub const DISCORD_API_BASE_URL: &str = "https://discord.com/api/v10";

/// The interactions route a deployed adam agent serves.
pub const DISCORD_INTERACTIONS_ROUTE: &str = "/eve/v1/discord";

/// Non-secret Discord application metadata resolved from a bot token.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DiscordApplicationPayload {
    pub id: String,
    pub name: String,
    pub verify_key: String,
}

/// Percent-encodes one path segment.
fn encode_segment(value: &str) -> String {
    value
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | '~') {
                ch.to_string()
            } else {
                format!("%{:02X}", ch as u32)
            }
        })
        .collect()
}

fn client() -> reqwest::Client {
    reqwest::Client::new()
}

/// The JSON body of the global command eve registers.
pub fn command_body(name: &str, description: &str) -> serde_json::Value {
    serde_json::json!({
        "name": name,
        "description": description,
        // CHAT_INPUT
        "type": 1,
        "options": [{
            "name": "message",
            "description": "What should the agent do?",
            // STRING
            "type": 3,
            "required": true,
        }],
    })
}

/// The interactions endpoint URL for a deployed agent.
pub fn interactions_endpoint_url(base_url: &str) -> String {
    format!(
        "{}{DISCORD_INTERACTIONS_ROUTE}",
        base_url.trim_end_matches('/')
    )
}

/// Validates a bot token and returns its Discord application.
pub async fn resolve_discord_application(
    bot_token: &str,
) -> SetupResult<super::setup::DiscordApplication> {
    let response = client()
        .get(format!("{DISCORD_API_BASE_URL}/oauth2/applications/@me"))
        .header("authorization", format!("Bot {bot_token}"))
        .header("content-type", "application/json")
        .send()
        .await
        .map_err(|error| SetupError::message(format!("Could not reach Discord: {error}")))?;
    if !response.status().is_success() {
        return Err(SetupError::message(format!(
            "Discord rejected the bot token (HTTP {}).",
            response.status().as_u16()
        )));
    }
    let payload: DiscordApplicationPayload = response
        .json()
        .await
        .map_err(|_| SetupError::message("Discord returned incomplete application details."))?;
    Ok(super::setup::DiscordApplication {
        id: payload.id,
        name: payload.name,
        public_key: payload.verify_key,
    })
}

/// Registers the global command consumed by the default Discord channel.
pub async fn register_discord_command(
    application_id: &str,
    bot_token: &str,
    command: &super::setup::DiscordCommand,
) -> SetupResult<()> {
    let response = client()
        .post(format!(
            "{DISCORD_API_BASE_URL}/applications/{}/commands",
            encode_segment(application_id)
        ))
        .header("authorization", format!("Bot {bot_token}"))
        .header("content-type", "application/json")
        .json(&command_body(&command.name, &command.description))
        .send()
        .await
        .map_err(|error| SetupError::message(format!("Could not reach Discord: {error}")))?;
    if !response.status().is_success() {
        return Err(SetupError::message(format!(
            "Discord command registration failed (HTTP {}).",
            response.status().as_u16()
        )));
    }
    Ok(())
}

/// Points Discord HTTP Interactions at the deployed agent.
pub async fn configure_discord_interactions_endpoint(
    bot_token: &str,
    base_url: &str,
) -> SetupResult<()> {
    let response = client()
        .patch(format!("{DISCORD_API_BASE_URL}/applications/@me"))
        .header("authorization", format!("Bot {bot_token}"))
        .header("content-type", "application/json")
        .json(&serde_json::json!({
            "interactions_endpoint_url": interactions_endpoint_url(base_url),
        }))
        .send()
        .await
        .map_err(|error| SetupError::message(format!("Could not reach Discord: {error}")))?;
    if !response.status().is_success() {
        return Err(SetupError::message(format!(
            "Discord rejected the interactions endpoint (HTTP {}).",
            response.status().as_u16()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_command_body_declares_one_required_string_option() {
        let body = command_body("ask", "Ask the adam agent");
        assert_eq!(body["name"], "ask");
        assert_eq!(body["type"], 1);
        assert_eq!(body["options"][0]["name"], "message");
        assert_eq!(body["options"][0]["type"], 3);
        assert_eq!(body["options"][0]["required"], true);
    }

    #[test]
    fn the_interactions_endpoint_is_the_agents_own_discord_route() {
        assert_eq!(
            interactions_endpoint_url("https://agent.example"),
            "https://agent.example/eve/v1/discord"
        );
        assert_eq!(
            interactions_endpoint_url("https://agent.example/"),
            "https://agent.example/eve/v1/discord"
        );
    }

    #[test]
    fn path_segments_are_percent_encoded() {
        assert_eq!(encode_segment("123"), "123");
        assert_eq!(encode_segment("a/b"), "a%2Fb");
        assert_eq!(encode_segment("a b"), "a%20b");
    }

    #[test]
    fn an_application_payload_parses_its_public_key() {
        let payload: DiscordApplicationPayload =
            serde_json::from_str(r#"{"id":"1","name":"a","verify_key":"k"}"#).expect("parse");
        assert_eq!(payload.verify_key, "k");
    }
}
