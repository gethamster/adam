//! Ports eve's `public/channels/linear/auth.ts`.
//!
//! eve keeps Linear access tokens out of model-visible context. Channel helpers resolve them
//! only when verifying inbound webhooks or calling Linear's GraphQL API to emit Agent Activities.
//!
//! eve's `auth.ts` falls back to `process.env.LINEAR_AGENT_ACCESS_TOKEN` / `LINEAR_ACCESS_TOKEN`
//! / `LINEAR_API_KEY` / `LINEAR_API_TOKEN` / `LINEAR_WEBHOOK_SECRET` when no explicit credential
//! is supplied. `clippy.toml` disallows calling `std::env::var` directly anywhere in this crate,
//! so that fallback goes through the injected [`ChannelEnv`] seam (`crate::env`) instead of
//! `process.env` directly — [`LinearChannelCredentials::env`] defaults to
//! [`crate::env::process_env`], and tests inject a [`crate::env::MapEnv`].

use std::sync::Arc;

use crate::BoxError;
use crate::BoxFuture;
use crate::env::{ChannelEnv, SharedEnv, process_env};
use crate::verify::LinearWebhookVerifier;

/// A Linear OAuth app-token / API key, or an async resolver for one.
#[derive(Clone)]
pub enum LinearAccessToken {
    Static(String),
    Resolver(Arc<dyn Fn() -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>),
}

impl LinearAccessToken {
    pub fn resolver<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        LinearAccessToken::Resolver(Arc::new(move || Box::pin(f())))
    }
}

impl From<String> for LinearAccessToken {
    fn from(value: String) -> Self {
        LinearAccessToken::Static(value)
    }
}
impl From<&str> for LinearAccessToken {
    fn from(value: &str) -> Self {
        LinearAccessToken::Static(value.to_string())
    }
}

/// A Linear webhook signing secret, or an async resolver for one.
#[derive(Clone)]
pub enum LinearWebhookSecret {
    Static(String),
    Resolver(Arc<dyn Fn() -> BoxFuture<'static, Result<String, BoxError>> + Send + Sync>),
}

impl LinearWebhookSecret {
    pub fn resolver<F, Fut>(f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<String, BoxError>> + Send + 'static,
    {
        LinearWebhookSecret::Resolver(Arc::new(move || Box::pin(f())))
    }
}

impl From<String> for LinearWebhookSecret {
    fn from(value: String) -> Self {
        LinearWebhookSecret::Static(value)
    }
}
impl From<&str> for LinearWebhookSecret {
    fn from(value: &str) -> Self {
        LinearWebhookSecret::Static(value.to_string())
    }
}

/// Credentials for the Linear channel.
///
/// `env` defaults to the real process environment ([`process_env`]) and backs the
/// `LINEAR_*`-variable fallback chain in [`resolve_linear_access_token`] /
/// [`resolve_linear_webhook_secret`], mirroring eve's `process.env.LINEAR_*` reads without this
/// crate calling `std::env::var` directly (see module docs).
#[derive(Clone)]
pub struct LinearChannelCredentials {
    /// OAuth app-token or API key used for Linear GraphQL calls. For the Agent surface this
    /// should usually be an OAuth token installed with `actor=app`. When absent, falls back to
    /// `LINEAR_AGENT_ACCESS_TOKEN`, then `LINEAR_ACCESS_TOKEN`, then `LINEAR_API_KEY`, then
    /// `LINEAR_API_TOKEN` from `env`.
    pub access_token: Option<LinearAccessToken>,
    /// Signing secret from the Linear webhook configuration. When absent, falls back to
    /// `LINEAR_WEBHOOK_SECRET` from `env`.
    pub webhook_secret: Option<LinearWebhookSecret>,
    /// Optional custom verifier for trusted webhook forwarders.
    pub webhook_verifier: Option<LinearWebhookVerifier>,
    /// Environment-variable source for the fallback chain above. Defaults to the real process
    /// environment; tests inject a [`crate::env::MapEnv`].
    pub env: SharedEnv,
}

impl Default for LinearChannelCredentials {
    fn default() -> Self {
        Self {
            access_token: None,
            webhook_secret: None,
            webhook_verifier: None,
            env: process_env(),
        }
    }
}

/// The credentials' configured environment source, or [`process_env`] when no credentials (and
/// so no `env` override) were supplied at all — every call site that resolves a credential from
/// an `Option<&LinearChannelCredentials>` uses this to find its [`ChannelEnv`].
pub fn credentials_env(credentials: Option<&LinearChannelCredentials>) -> SharedEnv {
    credentials
        .map(|credentials| credentials.env.clone())
        .unwrap_or_else(process_env)
}

/// Env vars checked, in order, when `token` is absent (eve: `token ?? process.env.LINEAR_AGENT_ACCESS_TOKEN
/// ?? process.env.LINEAR_ACCESS_TOKEN ?? process.env.LINEAR_API_KEY ?? process.env.LINEAR_API_TOKEN`).
const ACCESS_TOKEN_ENV_VARS: [&str; 4] = [
    "LINEAR_AGENT_ACCESS_TOKEN",
    "LINEAR_ACCESS_TOKEN",
    "LINEAR_API_KEY",
    "LINEAR_API_TOKEN",
];

/// Env var checked when `secret` is absent (eve: `secret ?? process.env.LINEAR_WEBHOOK_SECRET`).
const WEBHOOK_SECRET_ENV_VAR: &str = "LINEAR_WEBHOOK_SECRET";

/// Resolves the Linear access token: the explicit `token` first, else the first of
/// `LINEAR_AGENT_ACCESS_TOKEN` / `LINEAR_ACCESS_TOKEN` / `LINEAR_API_KEY` / `LINEAR_API_TOKEN`
/// present in `env`. Errors with a message naming the credential field the caller must supply.
pub async fn resolve_linear_access_token(
    token: Option<&LinearAccessToken>,
    env: &dyn ChannelEnv,
) -> Result<String, BoxError> {
    let resolved = match token {
        Some(LinearAccessToken::Static(value)) => Some(value.clone()),
        Some(LinearAccessToken::Resolver(resolve)) => Some(resolve().await?),
        None => ACCESS_TOKEN_ENV_VARS.iter().find_map(|name| env.var(name)),
    };
    resolved.ok_or_else(|| {
        "linearChannel: missing Linear access token. Pass credentials.access_token or set \
         LINEAR_AGENT_ACCESS_TOKEN, LINEAR_ACCESS_TOKEN, LINEAR_API_KEY, or LINEAR_API_TOKEN."
            .into()
    })
}

/// Resolves the Linear webhook secret: the explicit `secret` first, else `LINEAR_WEBHOOK_SECRET`
/// from `env`. Errors with a message naming the credential field the caller must supply.
pub async fn resolve_linear_webhook_secret(
    secret: Option<&LinearWebhookSecret>,
    env: &dyn ChannelEnv,
) -> Result<String, BoxError> {
    let resolved = match secret {
        Some(LinearWebhookSecret::Static(value)) => Some(value.clone()),
        Some(LinearWebhookSecret::Resolver(resolve)) => Some(resolve().await?),
        None => env.var(WEBHOOK_SECRET_ENV_VAR),
    };
    resolved.ok_or_else(|| {
        "linearChannel: missing webhook secret. Pass credentials.webhook_secret, set \
         LINEAR_WEBHOOK_SECRET, or supply credentials.webhook_verifier."
            .into()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    fn empty_env() -> MapEnv {
        MapEnv::default()
    }

    #[tokio::test]
    async fn resolves_a_static_access_token() {
        let token = LinearAccessToken::from("tok_123");
        assert_eq!(
            resolve_linear_access_token(Some(&token), &empty_env())
                .await
                .unwrap(),
            "tok_123"
        );
    }

    #[tokio::test]
    async fn resolves_an_async_access_token_resolver() {
        let token = LinearAccessToken::resolver(|| async { Ok("resolved".to_string()) });
        assert_eq!(
            resolve_linear_access_token(Some(&token), &empty_env())
                .await
                .unwrap(),
            "resolved"
        );
    }

    #[tokio::test]
    async fn missing_access_token_errors() {
        let error = resolve_linear_access_token(None, &empty_env())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("missing Linear access token"));
    }

    #[tokio::test]
    async fn missing_webhook_secret_errors() {
        let error = resolve_linear_webhook_secret(None, &empty_env())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("missing webhook secret"));
    }

    #[tokio::test]
    async fn each_access_token_env_var_resolves_alone() {
        for name in ACCESS_TOKEN_ENV_VARS {
            let env = MapEnv::new([(name, "from-env")]);
            assert_eq!(
                resolve_linear_access_token(None, &env).await.unwrap(),
                "from-env",
                "expected {name} alone to resolve"
            );
        }
    }

    #[tokio::test]
    async fn access_token_env_vars_are_checked_in_eves_exact_precedence_order() {
        // LINEAR_AGENT_ACCESS_TOKEN wins over everything else.
        let env = MapEnv::new([
            ("LINEAR_AGENT_ACCESS_TOKEN", "agent"),
            ("LINEAR_ACCESS_TOKEN", "access"),
            ("LINEAR_API_KEY", "key"),
            ("LINEAR_API_TOKEN", "token"),
        ]);
        assert_eq!(
            resolve_linear_access_token(None, &env).await.unwrap(),
            "agent"
        );

        // With LINEAR_AGENT_ACCESS_TOKEN absent, LINEAR_ACCESS_TOKEN wins.
        let env = MapEnv::new([
            ("LINEAR_ACCESS_TOKEN", "access"),
            ("LINEAR_API_KEY", "key"),
            ("LINEAR_API_TOKEN", "token"),
        ]);
        assert_eq!(
            resolve_linear_access_token(None, &env).await.unwrap(),
            "access"
        );

        // With both of those absent, LINEAR_API_KEY wins over LINEAR_API_TOKEN.
        let env = MapEnv::new([("LINEAR_API_KEY", "key"), ("LINEAR_API_TOKEN", "token")]);
        assert_eq!(
            resolve_linear_access_token(None, &env).await.unwrap(),
            "key"
        );

        // Only LINEAR_API_TOKEN present.
        let env = MapEnv::new([("LINEAR_API_TOKEN", "token")]);
        assert_eq!(
            resolve_linear_access_token(None, &env).await.unwrap(),
            "token"
        );
    }

    #[tokio::test]
    async fn explicit_access_token_wins_over_any_env_var() {
        let token = LinearAccessToken::from("explicit");
        let env = MapEnv::new([
            ("LINEAR_AGENT_ACCESS_TOKEN", "agent"),
            ("LINEAR_ACCESS_TOKEN", "access"),
            ("LINEAR_API_KEY", "key"),
            ("LINEAR_API_TOKEN", "token"),
        ]);
        assert_eq!(
            resolve_linear_access_token(Some(&token), &env)
                .await
                .unwrap(),
            "explicit"
        );
    }

    #[tokio::test]
    async fn webhook_secret_falls_back_to_its_env_var() {
        let env = MapEnv::new([("LINEAR_WEBHOOK_SECRET", "shh")]);
        assert_eq!(
            resolve_linear_webhook_secret(None, &env).await.unwrap(),
            "shh"
        );
    }

    #[tokio::test]
    async fn explicit_webhook_secret_wins_over_its_env_var() {
        let secret = LinearWebhookSecret::from("explicit-secret");
        let env = MapEnv::new([("LINEAR_WEBHOOK_SECRET", "shh")]);
        assert_eq!(
            resolve_linear_webhook_secret(Some(&secret), &env)
                .await
                .unwrap(),
            "explicit-secret"
        );
    }

    #[tokio::test]
    async fn missing_everywhere_still_errors_the_same_way() {
        let error = resolve_linear_access_token(None, &empty_env())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("missing Linear access token"));
        let error = resolve_linear_webhook_secret(None, &empty_env())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("missing webhook secret"));
    }

    #[test]
    fn default_credentials_use_the_real_process_environment() {
        let credentials = LinearChannelCredentials::default();
        // Just exercises the seam; doesn't assert a value since it depends on the host env.
        let _ = credentials.env.var("PATH");
    }
}
