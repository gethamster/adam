//! The `adam dev` host's model-credential route (`development-broker-server.ts`). Framework
//! neutral: the dev supervisor adapts its HTTP server's request into a [`BrokerRequest`].

use std::path::PathBuf;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_protocol::JsonValue;
use serde_json::json;

use super::ModelAuthResult;
use super::api_key::resolve_model_api_key;
use super::chatgpt::token_broker::{CodexTokenBroker, TokenReason};
use super::gateway_credential::{ModelAuthContext, resolve_gateway_model_credential};
use super::protocol::{
    CredentialKind, DEVELOPMENT_MODEL_CREDENTIAL_ROUTE, DEVELOPMENT_MODEL_REJECTED_HEADER,
    DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER, DevelopmentModelCredential, DevelopmentModelProvider,
    token_sha256_hex,
};
use super::store::ModelKeyProvider;

/// One control-plane request.
pub struct BrokerRequest<'a> {
    pub method: &'a str,
    pub path: &'a str,
    pub query: Option<&'a str>,
    /// Header lookup by lower-case name.
    pub header: &'a (dyn Fn(&str) -> Option<String> + Send + Sync),
}

/// The route's answer; always sent with `cache-control: no-store`.
#[derive(Clone, Debug, PartialEq)]
pub struct BrokerResponse {
    pub status: u16,
    pub body: JsonValue,
}

/// Where the host's credentials come from, injected so tests stub each resolver.
pub trait DevelopmentCredentialSources: Send + Sync {
    /// Reloads the app's development env files (`loadDevelopmentEnvironmentFiles`).
    fn load_environment(&self) -> ModelAuthContext;
    /// `resolveGatewayModelCredential`.
    fn gateway<'a>(
        &'a self,
        ctx: &'a ModelAuthContext,
        rejected_token: Option<&'a str>,
    ) -> BoxFuture<'a, ModelAuthResult<DevelopmentModelCredential>>;
    /// `resolveModelApiKey`.
    fn api_key<'a>(
        &'a self,
        ctx: &'a ModelAuthContext,
        provider: ModelKeyProvider,
    ) -> BoxFuture<'a, ModelAuthResult<String>>;
    /// The host's ChatGPT broker.
    fn chatgpt(
        &self,
        reason: TokenReason,
    ) -> BoxFuture<'_, ModelAuthResult<super::chatgpt::token::ChatGptToken>>;
}

/// The real sources: the app's env files over the host environment, the installed secret store
/// and the host's Codex token broker.
pub struct HostCredentialSources {
    pub app_root: PathBuf,
    pub base: ModelAuthContext,
    pub chatgpt: CodexTokenBroker,
}

impl DevelopmentCredentialSources for HostCredentialSources {
    fn load_environment(&self) -> ModelAuthContext {
        ModelAuthContext {
            env: self.base.env.with_development_env_files(&self.app_root),
            ..self.base.clone()
        }
    }
    fn gateway<'a>(
        &'a self,
        ctx: &'a ModelAuthContext,
        rejected_token: Option<&'a str>,
    ) -> BoxFuture<'a, ModelAuthResult<DevelopmentModelCredential>> {
        Box::pin(resolve_gateway_model_credential(ctx, rejected_token))
    }
    fn api_key<'a>(
        &'a self,
        ctx: &'a ModelAuthContext,
        provider: ModelKeyProvider,
    ) -> BoxFuture<'a, ModelAuthResult<String>> {
        Box::pin(resolve_model_api_key(provider, &ctx.env, &ctx.secrets))
    }
    fn chatgpt(
        &self,
        reason: TokenReason,
    ) -> BoxFuture<'_, ModelAuthResult<super::chatgpt::token::ChatGptToken>> {
        Box::pin(self.chatgpt.get_token(reason))
    }
}

fn response(status: u16, body: JsonValue) -> Option<BrokerResponse> {
    Some(BrokerResponse { status, body })
}

/// Constant-time string equality (`timingSafeEqualStrings`).
fn timing_safe_equal(a: &str, b: &str) -> bool {
    use sha2::{Digest, Sha256};
    let (a, b) = (Sha256::digest(a.as_bytes()), Sha256::digest(b.as_bytes()));
    a.iter()
        .zip(b.iter())
        .fold(0u8, |diff, (x, y)| diff | (x ^ y))
        == 0
}

/// `handleDevelopmentModelCredentialRequest`: `None` for any other route. Authentication and
/// validation happen before any credential is read; failures never expose resolver errors.
pub async fn handle_development_model_credential_request(
    request: &BrokerRequest<'_>,
    secret: &str,
    sources: &Arc<dyn DevelopmentCredentialSources>,
) -> Option<BrokerResponse> {
    if request.path != DEVELOPMENT_MODEL_CREDENTIAL_ROUTE {
        return None;
    }
    match (request.header)(DEVELOPMENT_WORKFLOW_TRANSPORT_HEADER) {
        Some(authorization) if timing_safe_equal(&authorization, secret) => {}
        _ => return response(401, json!({ "error": "Unauthorized" })),
    }
    if request.method != "GET" {
        return response(405, json!({ "error": "Method not allowed" }));
    }
    let provider = url::form_urlencoded::parse(request.query.unwrap_or("").as_bytes())
        .find(|(key, _)| key == "provider")
        .and_then(|(_, value)| DevelopmentModelProvider::parse(&value));
    let rejected = (request.header)(DEVELOPMENT_MODEL_REJECTED_HEADER);
    let valid_rejected = rejected.as_deref().is_none_or(|value| {
        value.len() == 64
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    });
    let (Some(provider), true) = (provider, valid_rejected) else {
        return response(400, json!({ "error": "Invalid credential request" }));
    };
    let was_rejected = |token: &str| rejected.as_deref() == Some(token_sha256_hex(token).as_str());
    let resolved: ModelAuthResult<DevelopmentModelCredential> = async {
        let ctx = sources.load_environment();
        Ok(match provider {
            DevelopmentModelProvider::Gateway => {
                let credential = sources.gateway(&ctx, None).await?;
                if was_rejected(&credential.token) && credential.kind == CredentialKind::Oauth {
                    sources.gateway(&ctx, Some(&credential.token)).await?
                } else {
                    credential
                }
            }
            DevelopmentModelProvider::ChatGpt => {
                let mut token = sources.chatgpt(TokenReason::Request).await?;
                if was_rejected(&token.token) {
                    token = sources.chatgpt(TokenReason::Rejected).await?;
                }
                DevelopmentModelCredential {
                    kind: CredentialKind::Oauth,
                    token: token.token,
                    team_id: None,
                    team_name: None,
                    account_id: token.account_id,
                    account_label: token.account_label,
                }
            }
            DevelopmentModelProvider::OpenAi
            | DevelopmentModelProvider::Anthropic
            | DevelopmentModelProvider::OpenRouter
            | DevelopmentModelProvider::Tuara => {
                let key_provider = match provider {
                    DevelopmentModelProvider::OpenAi => ModelKeyProvider::OpenAi,
                    DevelopmentModelProvider::Anthropic => ModelKeyProvider::Anthropic,
                    DevelopmentModelProvider::OpenRouter => ModelKeyProvider::OpenRouter,
                    DevelopmentModelProvider::Tuara => ModelKeyProvider::Tuara,
                    _ => unreachable!("only direct providers reach this branch"),
                };
                DevelopmentModelCredential::new(
                    CredentialKind::ApiKey,
                    sources.api_key(&ctx, key_provider).await?,
                )
            }
        })
    }
    .await;
    match resolved {
        Ok(credential) => response(
            200,
            serde_json::to_value(credential).unwrap_or(JsonValue::Null),
        ),
        Err(_) => response(
            503,
            json!({ "error": "The model connection is unavailable. Run /login to reconnect." }),
        ),
    }
}
