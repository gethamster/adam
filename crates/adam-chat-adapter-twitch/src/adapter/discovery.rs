//! Resolve incomplete bot identity before publishing an adapter or accepting agent effects.

use super::*;

fn login(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

impl TwitchAdapter {
    /// Builds an adapter from a bot ID or login, resolving the missing part using Helix.
    /// When both are supplied, this preserves the synchronous constructor's no-lookup path.
    /// No partial adapter escapes if discovery fails or returns another account.
    pub async fn discover_identity(config: TwitchAdapterConfig) -> Result<Self, TwitchError> {
        if !config.bot_user_id.is_empty() && !config.user_name.is_empty() {
            return Self::new(config);
        }
        if config.bot_user_id.is_empty() && !login(&config.user_name)
            || !config.bot_user_id.is_empty()
                && (!identifier(&config.bot_user_id) || config.bot_user_id.len() > 64)
        {
            return Err(TwitchError::InvalidConfiguration);
        }
        // This staging value is private, uninitialized and owned by this future: no Chat
        // state, routes or caller can observe it before its final identity is bound.
        let staged = Self::new_with_identity_validation(config, false)?;
        let by_id = !staged.config.bot_user_id.is_empty();
        let requested = if by_id {
            staged.config.bot_user_id.clone()
        } else {
            staged.config.user_name.to_ascii_lowercase()
        };
        let response = staged
            .api(
                Method::GET,
                "users",
                &[(if by_id { "id" } else { "login" }, &requested)],
                None,
                false,
            )
            .await?;
        let users = response["data"]
            .as_array()
            .filter(|users| users.len() == 1)
            .ok_or(TwitchError::InvalidResponse)?;
        let id = users[0]["id"]
            .as_str()
            .filter(|id| identifier(id) && id.len() <= 64)
            .ok_or(TwitchError::InvalidResponse)?;
        let name = users[0]["login"]
            .as_str()
            .filter(|name| login(name))
            .ok_or(TwitchError::InvalidResponse)?;
        if by_id && id != requested || !by_id && !name.eq_ignore_ascii_case(&requested) {
            return Err(TwitchError::InvalidResponse);
        }
        let config = TwitchAdapterConfig {
            bot_user_id: id.to_string(),
            user_name: name.to_ascii_lowercase(),
            ..staged.config
        };
        // Reuse the app grant locally; it was never persisted under an unresolved bot key.
        Ok(Self { config, ..staged })
    }
}
