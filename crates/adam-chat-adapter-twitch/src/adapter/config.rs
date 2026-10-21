//! Config-first Twitch defaults with an explicit, host-owned environment map (Chat #1005).

use std::collections::BTreeMap;

use base64::{
    Engine,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
};

use super::*;

/// Optional explicit values take priority over the corresponding `TWITCH_*` input, including
/// empty values. Credential-bearing configuration deliberately implements neither Debug nor serde.
#[derive(Default)]
pub struct TwitchConfigOverrides {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub webhook_secret: Option<String>,
    pub bot_user_id: Option<String>,
    pub user_name: Option<String>,
    pub api_url: Option<String>,
    pub auth_url: Option<String>,
    pub user_access_token: Option<String>,
    pub refresh_token: Option<String>,
    pub encryption_key: Option<String>,
}

fn key(encoded: String) -> Result<[u8; 32], TwitchError> {
    STANDARD
        .decode(&encoded)
        .or_else(|_| STANDARD_NO_PAD.decode(&encoded))
        .or_else(|_| URL_SAFE.decode(&encoded))
        .or_else(|_| URL_SAFE_NO_PAD.decode(&encoded))
        .map_err(|_| TwitchError::InvalidConfiguration)?
        .try_into()
        .map_err(|_| TwitchError::InvalidConfiguration)
}

impl TwitchAdapterConfig {
    /// Resolves SDK-compatible defaults from an explicit environment snapshot. The library
    /// reads no process environment. Use `discover_identity` when only bot ID or login is known.
    pub fn from_environment(
        overrides: TwitchConfigOverrides,
        environment: &BTreeMap<String, String>,
    ) -> Result<Self, TwitchError> {
        let pick =
            |value: Option<String>, name: &str| value.or_else(|| environment.get(name).cloned());
        let config = Self {
            client_id: pick(overrides.client_id, "TWITCH_CLIENT_ID").unwrap_or_default(),
            client_secret: pick(overrides.client_secret, "TWITCH_CLIENT_SECRET")
                .unwrap_or_default(),
            webhook_secret: pick(overrides.webhook_secret, "TWITCH_WEBHOOK_SECRET")
                .unwrap_or_default(),
            bot_user_id: pick(overrides.bot_user_id, "TWITCH_BOT_USER_ID").unwrap_or_default(),
            user_name: pick(overrides.user_name, "TWITCH_BOT_USERNAME").unwrap_or_default(),
            api_url: pick(overrides.api_url, "TWITCH_API_BASE_URL"),
            auth_url: pick(overrides.auth_url, "TWITCH_AUTH_BASE_URL"),
            user_access_token: pick(overrides.user_access_token, "TWITCH_USER_ACCESS_TOKEN"),
            refresh_token: pick(overrides.refresh_token, "TWITCH_REFRESH_TOKEN"),
            encryption_key: pick(overrides.encryption_key, "TWITCH_ENCRYPTION_KEY")
                .map(key)
                .transpose()?,
        };
        if config.bot_user_id.is_empty() && config.user_name.is_empty() {
            return Err(TwitchError::InvalidConfiguration);
        }
        TwitchAdapter::validate_config(&config, false)?;
        Ok(config)
    }
}
