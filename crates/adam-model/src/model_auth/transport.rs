//! Applying a model credential at call time (`internal/model-auth/transport.ts`,
//! `public/models/openai/chatgpt/transport.ts`).
//!
//! A provider client holds a [`ModelAuth`]: either a fixed API key or a
//! [`ModelCredentialSource`] consulted on every request, so a model constructed before `/login`
//! (or before a team switch) always uses the current connection. The credential only ever lands in
//! request headers — never in a model's identity, its `Debug` form or a request body.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::context::CancelToken;

use super::api_key::resolve_model_api_key;
use super::broker_client::{development_model_broker_available, read_development_model_credential};
use super::chatgpt::token_broker::{CodexTokenBroker, TokenReason, default_codex_token_broker};
use super::gateway_credential::{ModelAuthContext, resolve_gateway_model_credential};
use super::protocol::{CredentialKind, DevelopmentModelCredential, DevelopmentModelProvider};
use super::store::ModelKeyProvider;
use super::vercel::VERCEL_TEAM_HEADER;
use crate::error::{ModelError, ModelResult};
use crate::http;

/// Resolves the credential for one request.
pub trait ModelCredentialSource: Send + Sync {
    /// The current credential; `rejected` names a token the provider just refused.
    fn resolve<'a>(
        &'a self,
        rejected: Option<&'a str>,
        abort: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>>;
    /// Whether a `401` for `credential` should be replayed once with a refreshed credential.
    fn retry_unauthorized(&self, credential: &DevelopmentModelCredential) -> bool;
}

/// How a provider client authenticates.
#[derive(Clone)]
pub enum ModelAuth {
    /// A fixed API key.
    ApiKey(String),
    /// A credential resolved per request.
    Source(Arc<dyn ModelCredentialSource>),
}

impl std::fmt::Debug for ModelAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ApiKey(_) => f.write_str("ModelAuth::ApiKey(<redacted>)"),
            Self::Source(_) => f.write_str("ModelAuth::Source(..)"),
        }
    }
}

impl From<String> for ModelAuth {
    fn from(key: String) -> Self {
        Self::ApiKey(key)
    }
}

impl From<&str> for ModelAuth {
    fn from(key: &str) -> Self {
        Self::ApiKey(key.to_string())
    }
}

impl From<&String> for ModelAuth {
    fn from(key: &String) -> Self {
        Self::ApiKey(key.clone())
    }
}

impl ModelAuth {
    async fn resolve(
        &self,
        rejected: Option<&str>,
        abort: Option<&CancelToken>,
    ) -> ModelResult<DevelopmentModelCredential> {
        match self {
            Self::ApiKey(key) => Ok(DevelopmentModelCredential::new(CredentialKind::ApiKey, key)),
            Self::Source(source) => source.resolve(rejected, abort).await,
        }
    }
    fn retry_unauthorized(&self, credential: &DevelopmentModelCredential) -> bool {
        match self {
            Self::ApiKey(_) => false,
            Self::Source(source) => source.retry_unauthorized(credential),
        }
    }
}

/// `Authorization: Bearer <token>`, plus the AI Gateway team header for a team credential.
pub fn apply_bearer(
    builder: reqwest::RequestBuilder,
    credential: &DevelopmentModelCredential,
) -> reqwest::RequestBuilder {
    let builder = builder.bearer_auth(&credential.token);
    match &credential.team_id {
        Some(team) if !team.is_empty() => builder.header(VERCEL_TEAM_HEADER, team),
        _ => builder,
    }
}

/// Sends one request authenticated by `auth`, replaying it once with a refreshed credential after
/// a `401` the source asks to retry, then projects failures into [`ModelError`].
pub async fn send_authenticated(
    provider: &str,
    auth: &ModelAuth,
    abort: Option<&CancelToken>,
    build: impl Fn(&DevelopmentModelCredential) -> reqwest::RequestBuilder,
) -> ModelResult<reqwest::Response> {
    let credential = auth.resolve(None, abort).await?;
    let response = http::send_raw(provider, build(&credential), abort).await?;
    if response.status().as_u16() != 401 || !auth.retry_unauthorized(&credential) {
        return http::project_response(provider, response).await;
    }
    drop(response);
    let refreshed = auth.resolve(Some(&credential.token), abort).await?;
    let response = http::send_raw(provider, build(&refreshed), abort).await?;
    http::project_response(provider, response).await
}

/// Additive raw response boundary for adapters which bound and sanitize their own error bodies.
/// Existing adapters retain `send_authenticated` and its error projection unchanged.
pub(crate) async fn send_authenticated_raw(
    provider: &str,
    auth: &ModelAuth,
    abort: Option<&CancelToken>,
    build: impl Fn(&DevelopmentModelCredential) -> reqwest::RequestBuilder,
) -> ModelResult<reqwest::Response> {
    let mut rejected = None;
    for attempt in 0..2 {
        if abort.is_some_and(CancelToken::is_cancelled) {
            return Err(ModelError::Aborted);
        }
        let credential = match abort {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => return Err(ModelError::Aborted),
                credential = auth.resolve(rejected.as_deref(), abort) => credential?,
            },
            None => auth.resolve(rejected.as_deref(), abort).await?,
        };
        if credential.token.trim().is_empty() {
            return Err(ModelError::config("Model credential must not be empty."));
        }
        if abort.is_some_and(CancelToken::is_cancelled) {
            return Err(ModelError::Aborted);
        }
        let response = http::send_raw(provider, build(&credential), abort).await?;
        if abort.is_some_and(CancelToken::is_cancelled) {
            return Err(ModelError::Aborted);
        }
        if attempt == 1
            || response.status().as_u16() != 401
            || !auth.retry_unauthorized(&credential)
        {
            return Ok(response);
        }
        rejected = Some(credential.token);
        drop(response);
    }
    unreachable!("the second authenticated response returns without further replay")
}

/// Resolves one credential and consumes one request factory. Owned upload streams
/// cannot be cloned or replayed, including when a credential source retries 401s.
pub(crate) async fn send_authenticated_once_raw(
    provider: &str,
    auth: &ModelAuth,
    abort: Option<&CancelToken>,
    build: impl FnOnce(&DevelopmentModelCredential) -> reqwest::RequestBuilder,
) -> ModelResult<reqwest::Response> {
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(ModelError::Aborted);
    }
    let credential = match abort {
        Some(token) => tokio::select! {
            biased;
            _ = token.cancelled() => return Err(ModelError::Aborted),
            credential = auth.resolve(None, abort) => credential?,
        },
        None => auth.resolve(None, abort).await?,
    };
    if credential.token.trim().is_empty() {
        return Err(ModelError::config("Model credential must not be empty."));
    }
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(ModelError::Aborted);
    }
    let response = http::send_raw(provider, build(&credential), abort).await?;
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(ModelError::Aborted);
    }
    Ok(response)
}

fn context(ctx: &Option<ModelAuthContext>) -> ModelAuthContext {
    ctx.clone().unwrap_or_else(ModelAuthContext::process)
}

/// A direct provider's key: the dev host's broker under `adam dev`, else `resolveModelApiKey`
/// (`createDirectModelFetch`).
#[derive(Clone, Debug)]
pub struct DirectKeySource {
    pub provider: ModelKeyProvider,
    /// The context to read; `None` reads the live process environment and installed store.
    pub ctx: Option<ModelAuthContext>,
}

impl DirectKeySource {
    pub fn new(provider: ModelKeyProvider) -> Self {
        Self {
            provider,
            ctx: None,
        }
    }
}

impl ModelCredentialSource for DirectKeySource {
    fn resolve<'a>(
        &'a self,
        _rejected: Option<&'a str>,
        abort: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        Box::pin(async move {
            if abort.is_some_and(CancelToken::is_cancelled) {
                return Err(ModelError::Aborted);
            }
            let ctx = context(&self.ctx);
            let broker = match self.provider {
                ModelKeyProvider::OpenAi => DevelopmentModelProvider::OpenAi,
                ModelKeyProvider::Anthropic => DevelopmentModelProvider::Anthropic,
                ModelKeyProvider::OpenRouter => DevelopmentModelProvider::OpenRouter,
                ModelKeyProvider::Tuara => DevelopmentModelProvider::Tuara,
                ModelKeyProvider::AiGatewayKey => DevelopmentModelProvider::Gateway,
            };
            if let Some(credential) =
                read_development_model_credential(&ctx.env, broker, None, abort).await?
            {
                return Ok(credential);
            }
            let key = resolve_model_api_key(self.provider, &ctx.env, &ctx.secrets).await?;
            Ok(DevelopmentModelCredential::new(CredentialKind::ApiKey, key))
        })
    }
    fn retry_unauthorized(&self, _credential: &DevelopmentModelCredential) -> bool {
        false
    }
}

/// The local AI Gateway connection (`createLocalGateway`): the dev host's broker, else the
/// connection `/login` selected. A rejected OAuth token is refreshed and the request replayed.
#[derive(Clone, Debug, Default)]
pub struct LocalGatewaySource {
    /// The context to read; `None` reads the live process environment and installed store.
    pub ctx: Option<ModelAuthContext>,
}

impl ModelCredentialSource for LocalGatewaySource {
    fn resolve<'a>(
        &'a self,
        rejected: Option<&'a str>,
        abort: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        Box::pin(async move {
            if abort.is_some_and(CancelToken::is_cancelled) {
                return Err(ModelError::Aborted);
            }
            let ctx = context(&self.ctx);
            if let Some(credential) = read_development_model_credential(
                &ctx.env,
                DevelopmentModelProvider::Gateway,
                rejected,
                abort,
            )
            .await?
            {
                return Ok(credential);
            }
            Ok(resolve_gateway_model_credential(&ctx, rejected).await?)
        })
    }
    fn retry_unauthorized(&self, credential: &DevelopmentModelCredential) -> bool {
        credential.kind == CredentialKind::Oauth
    }
}

/// Whether bare gateway ids should use [`LocalGatewaySource`] (`createLocalGateway`'s gate):
/// only under `adam dev`, with the broker or a gateway connection selected.
pub fn local_gateway_enabled(env: &super::ModelAuthEnv) -> bool {
    if !env.is_dev() {
        return false;
    }
    development_model_broker_available(env)
        || matches!(
            env.get(super::env::MODEL_CONNECTION_ENV).as_deref(),
            Some("vercel" | "vercel-cli" | "ai-gateway-key" | "ai-gateway-project")
        )
}

/// The ChatGPT subscription credential (`createCodexFetch`'s resolver): an explicit broker, else
/// the dev host's broker, else this process's default broker. Any `401` is replayed once.
#[derive(Clone, Debug, Default)]
pub struct ChatGptSource {
    pub broker: Option<CodexTokenBroker>,
    /// The context to read; `None` reads the live process environment.
    pub ctx: Option<ModelAuthContext>,
}

impl ModelCredentialSource for ChatGptSource {
    fn resolve<'a>(
        &'a self,
        rejected: Option<&'a str>,
        abort: Option<&'a CancelToken>,
    ) -> BoxFuture<'a, ModelResult<DevelopmentModelCredential>> {
        Box::pin(async move {
            let reason = if rejected.is_some() {
                TokenReason::Rejected
            } else {
                TokenReason::Request
            };
            let broker = match &self.broker {
                Some(broker) => broker.clone(),
                None => {
                    let env = context(&self.ctx).env;
                    if let Some(credential) = read_development_model_credential(
                        &env,
                        DevelopmentModelProvider::ChatGpt,
                        rejected,
                        abort,
                    )
                    .await?
                    {
                        return Ok(credential);
                    }
                    default_codex_token_broker()
                }
            };
            let token = broker.get_token(reason).await?;
            Ok(DevelopmentModelCredential {
                kind: CredentialKind::Oauth,
                token: token.token,
                team_id: None,
                team_name: None,
                account_id: token.account_id,
                account_label: token.account_label,
            })
        })
    }
    fn retry_unauthorized(&self, _credential: &DevelopmentModelCredential) -> bool {
        true
    }
}
