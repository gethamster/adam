//! Shared shape for Discord credentials materialized directly or from an async provider
//! (`DiscordApplicationId`, `DiscordBotToken`, `DiscordPublicKey` in `api.ts` / `verify.ts`).
//!
//! eve types each of these as `string | (() => string | Promise<string>)`. Rust has no
//! structural union type, so [`DiscordSecret`] is the one concrete shape and `DiscordApplicationId`
//! / `DiscordBotToken` / `DiscordPublicKey` alias it, matching eve's three named unions.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::BoxError;

type ProviderFuture = Pin<Box<dyn Future<Output = Result<String, BoxError>> + Send>>;

/// An async secret provider closure (the `() => string | Promise<string>` arm of eve's union).
pub type DiscordSecretProvider = Arc<dyn Fn() -> ProviderFuture + Send + Sync>;

/// A Discord credential, materialized directly or resolved from an async provider.
#[derive(Clone)]
pub enum DiscordSecret {
    Value(String),
    Provider(DiscordSecretProvider),
}

impl std::fmt::Debug for DiscordSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DiscordSecret::Value(_) => f.write_str("DiscordSecret::Value(..)"),
            DiscordSecret::Provider(_) => f.write_str("DiscordSecret::Provider(..)"),
        }
    }
}

impl From<String> for DiscordSecret {
    fn from(value: String) -> Self {
        DiscordSecret::Value(value)
    }
}

impl From<&str> for DiscordSecret {
    fn from(value: &str) -> Self {
        DiscordSecret::Value(value.to_string())
    }
}

impl DiscordSecret {
    /// Builds a provider-backed secret from an async closure.
    pub fn provider<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        DiscordSecret::Provider(Arc::new(move || Box::pin(f())))
    }

    /// Resolves the materialized value.
    pub async fn resolve(&self) -> Result<String, BoxError> {
        match self {
            DiscordSecret::Value(value) => Ok(value.clone()),
            DiscordSecret::Provider(provider) => provider().await,
        }
    }
}

/// Discord application id, materialized directly or from an async secret provider.
pub type DiscordApplicationId = DiscordSecret;
/// Discord bot token, materialized directly or from an async secret provider.
pub type DiscordBotToken = DiscordSecret;
/// Discord application public key, materialized directly or from an async secret provider.
pub type DiscordPublicKey = DiscordSecret;

/// Reads an environment variable at resolution time, matching eve's `process.env.DISCORD_*`
/// fallback. `clippy.toml` disallows `std::env::var` outside a narrow, explicitly-audited
/// boundary; this is that boundary for the whole crate.
#[allow(clippy::disallowed_methods)]
pub(crate) fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// Resolves a [`DiscordApplicationId`], falling back to `DISCORD_APPLICATION_ID`.
pub async fn resolve_discord_application_id(
    application_id: Option<&DiscordApplicationId>,
) -> Result<String, BoxError> {
    resolve_with_env_fallback(
        application_id,
        "DISCORD_APPLICATION_ID",
        "DISCORD_APPLICATION_ID is required.",
    )
    .await
}

/// Resolves a [`DiscordBotToken`], falling back to `DISCORD_BOT_TOKEN`.
pub async fn resolve_discord_bot_token(
    bot_token: Option<&DiscordBotToken>,
) -> Result<String, BoxError> {
    resolve_with_env_fallback(
        bot_token,
        "DISCORD_BOT_TOKEN",
        "DISCORD_BOT_TOKEN is required.",
    )
    .await
}

/// Resolves a [`DiscordPublicKey`], falling back to `DISCORD_PUBLIC_KEY`.
pub async fn resolve_discord_public_key(
    public_key: Option<&DiscordPublicKey>,
) -> Result<String, BoxError> {
    resolve_with_env_fallback(
        public_key,
        "DISCORD_PUBLIC_KEY",
        "DISCORD_PUBLIC_KEY is required.",
    )
    .await
}

async fn resolve_with_env_fallback(
    secret: Option<&DiscordSecret>,
    env_name: &str,
    missing_message: &str,
) -> Result<String, BoxError> {
    match secret {
        Some(secret) => secret.resolve().await,
        None => match env_var(env_name) {
            Some(value) => Ok(value),
            None => Err(missing_message.into()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resolves_a_direct_value() {
        let secret = DiscordSecret::from("value-1");
        assert_eq!(secret.resolve().await.unwrap(), "value-1");
    }

    #[tokio::test]
    async fn resolves_a_provider() {
        let secret = DiscordSecret::provider(|| async { Ok("from-provider".to_string()) });
        assert_eq!(secret.resolve().await.unwrap(), "from-provider");
    }

    #[tokio::test]
    async fn errors_when_missing_and_unset() {
        // SAFETY-equivalent: no env fallback configured for this made-up name in test envs.
        let error = resolve_with_env_fallback(
            None,
            "ADAM_CHANNEL_DISCORD_TEST_UNSET_VAR",
            "ADAM_CHANNEL_DISCORD_TEST_UNSET_VAR is required.",
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("is required"));
    }
}
