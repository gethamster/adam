//! Listing the models a connection can use (`internal/model-auth/available-models.ts`).
//!
//! `/login` validates a pasted OpenAI or Anthropic key by listing that provider's models, and the
//! model picker (`/login`'s "Choose an available model" and `/model`) offers the ids a helper
//! connection (`openai-api/…`, `anthropic-api/…`, `chatgpt/…`) can actually reach. Catalogs are
//! read through [`auth_json`], so redirects are refused, the response is capped at
//! [`MODEL_CATALOG_MAX_BYTES`] and no error ever echoes the key or the provider's response.

use adam_definitions::agent::ModelHelper;
use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;

use super::api_key::resolve_model_api_key;
use super::chatgpt::{CodexTokenBroker, TokenReason, default_codex_token_broker};
use super::gateway_credential::ModelAuthContext;
use super::http_json::{AUTH_JSON_TIMEOUT, auth_client, auth_json};
use super::store::ModelKeyProvider;
use super::{ModelAuthError, ModelAuthResult};

/// Catalog responses may embed long per-model instructions (ChatGPT's do), so the cap is far
/// above [`super::http_json::AUTH_JSON_MAX_BYTES`] (`MODEL_CATALOG_MAX_BYTES`).
pub const MODEL_CATALOG_MAX_BYTES: usize = 8 * 1024 * 1024;

/// The Codex client version the ChatGPT catalog is asked for.
pub const CODEX_CATALOG_CLIENT_VERSION: &str = "0.148.0";

/// Where each catalog lives; tests point these at a local server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelCatalogEndpoints {
    pub openai: String,
    pub anthropic: String,
    pub openrouter: String,
    pub openrouter_key: String,
    pub tuara: String,
    pub tuara_key: String,
    pub chatgpt: String,
}

impl Default for ModelCatalogEndpoints {
    fn default() -> Self {
        Self {
            openai: "https://api.openai.com/v1/models".into(),
            anthropic: "https://api.anthropic.com/v1/models?limit=1000".into(),
            openrouter: format!("{}/models", crate::resolve::OPENROUTER_BASE_URL),
            openrouter_key: format!("{}/key", crate::resolve::OPENROUTER_BASE_URL),
            tuara: format!("{}/models", crate::resolve::TUARA_BASE_URL),
            tuara_key: "https://tuara.com/account/api/v1/auth/introspect".into(),
            chatgpt: format!(
                "https://chatgpt.com/backend-api/codex/models?client_version={CODEX_CATALOG_CLIENT_VERSION}"
            ),
        }
    }
}

/// A provider whose models are listed with an API key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectModelProvider {
    OpenAi,
    Anthropic,
    OpenRouter,
    Tuara,
}

impl DirectModelProvider {
    fn key_provider(self) -> ModelKeyProvider {
        match self {
            Self::OpenAi => ModelKeyProvider::OpenAi,
            Self::Anthropic => ModelKeyProvider::Anthropic,
            Self::OpenRouter => ModelKeyProvider::OpenRouter,
            Self::Tuara => ModelKeyProvider::Tuara,
        }
    }
}

/// `availableDirectModels`: the ids `key` can use at the provider.
pub async fn available_direct_models(
    provider: DirectModelProvider,
    key: &str,
    abort: Option<&CancelToken>,
) -> ModelAuthResult<Vec<String>> {
    available_direct_models_at(&ModelCatalogEndpoints::default(), provider, key, abort).await
}

/// [`available_direct_models`] against explicit endpoints.
pub async fn available_direct_models_at(
    endpoints: &ModelCatalogEndpoints,
    provider: DirectModelProvider,
    key: &str,
    abort: Option<&CancelToken>,
) -> ModelAuthResult<Vec<String>> {
    // Both routers expose public model catalogs; validate the credential separately.
    let key_endpoint = match provider {
        DirectModelProvider::OpenRouter => Some(&endpoints.openrouter_key),
        DirectModelProvider::Tuara => Some(&endpoints.tuara_key),
        _ => None,
    };
    if let Some(endpoint) = key_endpoint {
        let value = auth_json(
            auth_client().get(endpoint).bearer_auth(key),
            super::http_json::AUTH_JSON_MAX_BYTES,
            AUTH_JSON_TIMEOUT,
            abort,
        )
        .await?;
        let valid = value
            .get("data")
            .and_then(JsonValue::as_object)
            .is_some_and(|data| {
                data.get("active") != Some(&JsonValue::Bool(false))
                    && data.get("disabled") != Some(&JsonValue::Bool(true))
            });
        if !valid {
            return Err(ModelAuthError::message(
                "The provider could not validate this key. Check it and retry /login.",
            ));
        }
    }
    let request = match provider {
        DirectModelProvider::OpenAi => auth_client().get(&endpoints.openai).bearer_auth(key),
        DirectModelProvider::OpenRouter => {
            auth_client().get(&endpoints.openrouter).bearer_auth(key)
        }
        DirectModelProvider::Tuara => auth_client().get(&endpoints.tuara).bearer_auth(key),
        DirectModelProvider::Anthropic => auth_client()
            .get(&endpoints.anthropic)
            .header("x-api-key", key)
            .header("anthropic-version", "2023-06-01"),
    };
    let value = auth_json(request, MODEL_CATALOG_MAX_BYTES, AUTH_JSON_TIMEOUT, abort).await?;
    let Some(JsonValue::Array(models)) = value.get("data") else {
        return Err(ModelAuthError::message(
            "The provider could not validate this key. Check it and retry /login.",
        ));
    };
    Ok(models
        .iter()
        .filter_map(|model| model.get("id").and_then(JsonValue::as_str))
        .map(str::to_string)
        .collect())
}

/// `availableHelperModels`: the ids a helper connection can use, with the key or ChatGPT sign-in
/// the connection resolves to right now.
pub async fn available_helper_models(
    helper: ModelHelper,
    ctx: &ModelAuthContext,
    abort: Option<&CancelToken>,
) -> ModelAuthResult<Vec<String>> {
    available_helper_models_at(&ModelCatalogEndpoints::default(), helper, ctx, None, abort).await
}

/// [`available_helper_models`] against explicit endpoints and, for ChatGPT, an explicit token
/// broker (`None` uses [`default_codex_token_broker`]).
pub async fn available_helper_models_at(
    endpoints: &ModelCatalogEndpoints,
    helper: ModelHelper,
    ctx: &ModelAuthContext,
    broker: Option<&CodexTokenBroker>,
    abort: Option<&CancelToken>,
) -> ModelAuthResult<Vec<String>> {
    let direct = match helper {
        ModelHelper::Openai => Some(DirectModelProvider::OpenAi),
        ModelHelper::Anthropic => Some(DirectModelProvider::Anthropic),
        ModelHelper::Openrouter => Some(DirectModelProvider::OpenRouter),
        ModelHelper::Tuara => Some(DirectModelProvider::Tuara),
        ModelHelper::Chatgpt => None,
    };
    if let Some(provider) = direct {
        let key = resolve_model_api_key(provider.key_provider(), &ctx.env, &ctx.secrets).await?;
        return available_direct_models_at(endpoints, provider, &key, abort).await;
    }
    let token = match broker {
        Some(broker) => broker.get_token(TokenReason::Request).await?,
        None => {
            default_codex_token_broker()
                .get_token(TokenReason::Request)
                .await?
        }
    };
    let mut request = auth_client()
        .get(&endpoints.chatgpt)
        .bearer_auth(&token.token)
        .header("originator", "eve");
    if let Some(account) = &token.account_id {
        request = request.header("ChatGPT-Account-Id", account);
    }
    let value = auth_json(request, MODEL_CATALOG_MAX_BYTES, AUTH_JSON_TIMEOUT, abort).await?;
    let Some(JsonValue::Array(models)) = value.get("models") else {
        return Err(ModelAuthError::message(
            "Could not load ChatGPT models. Check your connection and retry /login.",
        ));
    };
    Ok(models
        .iter()
        .filter(|model| model.get("visibility").and_then(JsonValue::as_str) != Some("hide"))
        .filter_map(|model| model.get("slug").and_then(JsonValue::as_str))
        .map(str::to_string)
        .collect())
}

#[cfg(test)]
mod tests {
    //! Port of `internal/model-auth/available-models.test.ts`.

    use std::sync::Arc;

    use serde_json::json;
    use wiremock::matchers::{header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::model_auth::ModelAuthEnv;
    use crate::model_auth::chatgpt::ChatGptToken;
    use crate::model_auth::chatgpt::app_server::CodexAppServer;
    use crate::model_auth::chatgpt::credential_store::{
        ChatGptCredentialStore, SessionChatGptCredentialStore,
    };
    use crate::model_auth::chatgpt::oauth::ChatGptCredentials;
    use crate::model_auth::chatgpt::token::system_now;
    use crate::model_auth::store::{MemoryModelSecretStore, ModelSecrets};

    struct NoCodex;

    impl CodexAppServer for NoCodex {
        fn resolve_token(
            &self,
            _force_refresh: bool,
            _now_ms: u64,
        ) -> adam_definitions::BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
            Box::pin(async { Err(ModelAuthError::CodexBinaryNotFound) })
        }
    }

    async fn signed_in_broker() -> CodexTokenBroker {
        let secrets = Arc::new(ModelSecrets::new(Arc::new(MemoryModelSecretStore::new())));
        let store: Arc<dyn ChatGptCredentialStore> =
            Arc::new(SessionChatGptCredentialStore::new(Arc::new(
                crate::model_auth::chatgpt::credential_store::SecretChatGptSessionStorage::new(
                    secrets,
                ),
            )));
        store
            .replace(&ChatGptCredentials {
                access_token: "test-token".into(),
                refresh_token: "refresh".into(),
                expires_at: crate::model_auth::vercel::now_ms() + 3_600_000,
                account_id: Some("test-account".into()),
                account_label: None,
            })
            .await
            .expect("sign in");
        CodexTokenBroker::new(Arc::new(NoCodex), store, system_now())
    }

    fn ctx() -> ModelAuthContext {
        ModelAuthContext::new(
            ModelAuthEnv::from_map::<&str, &str>([]),
            Arc::new(ModelSecrets::new(Arc::new(MemoryModelSecretStore::new()))),
        )
    }

    fn endpoints(server: &MockServer) -> ModelCatalogEndpoints {
        ModelCatalogEndpoints {
            openai: format!("{}/v1/models", server.uri()),
            anthropic: format!("{}/v1/models?limit=1000", server.uri()),
            openrouter: format!("{}/openrouter/models", server.uri()),
            openrouter_key: format!("{}/openrouter/key", server.uri()),
            tuara: format!("{}/tuara/models", server.uri()),
            tuara_key: format!("{}/tuara/key", server.uri()),
            chatgpt: format!(
                "{}/backend-api/codex/models?client_version={CODEX_CATALOG_CLIENT_VERSION}",
                server.uri()
            ),
        }
    }

    #[tokio::test]
    async fn inactive_router_keys_are_rejected_before_listing_models() {
        for metadata in [json!({"active": false}), json!({"disabled": true})] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/tuara/key"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": metadata})))
                .expect(1)
                .mount(&server)
                .await;
            assert!(
                available_direct_models_at(
                    &endpoints(&server),
                    DirectModelProvider::Tuara,
                    "inactive-key",
                    None
                )
                .await
                .is_err()
            );
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn router_catalogs_validate_the_key_before_returning_public_model_ids() {
        for (provider, prefix) in [
            (DirectModelProvider::OpenRouter, "openrouter"),
            (DirectModelProvider::Tuara, "tuara"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(format!("/{prefix}/key")))
                .and(header("authorization", "Bearer router-key"))
                .respond_with(
                    ResponseTemplate::new(200).set_body_json(json!({"data": {"kind": "api"}})),
                )
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path(format!("/{prefix}/models")))
                .and(header("authorization", "Bearer router-key"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"data": [{"id": "openai/gpt-oss-120b"}]})),
                )
                .expect(1)
                .mount(&server)
                .await;
            assert_eq!(
                available_direct_models_at(&endpoints(&server), provider, "router-key", None)
                    .await
                    .unwrap(),
                vec!["openai/gpt-oss-120b"]
            );
        }
    }

    #[tokio::test]
    async fn rejected_router_keys_never_fall_through_to_the_public_catalog() {
        for (provider, prefix) in [
            (DirectModelProvider::OpenRouter, "openrouter"),
            (DirectModelProvider::Tuara, "tuara"),
        ] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(format!("/{prefix}/key")))
                .respond_with(ResponseTemplate::new(401).set_body_json(json!({"error": "invalid"})))
                .expect(1)
                .mount(&server)
                .await;
            assert!(
                available_direct_models_at(&endpoints(&server), provider, "bad-key", None)
                    .await
                    .is_err()
            );
            assert_eq!(server.received_requests().await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn loads_chatgpt_catalogs_with_large_embedded_model_instructions_after_sign_in() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/backend-api/codex/models"))
            .and(query_param("client_version", CODEX_CATALOG_CLIENT_VERSION))
            .and(header("ChatGPT-Account-Id", "test-account"))
            .and(header("authorization", "Bearer test-token"))
            .and(header("originator", "eve"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "models": [
                    { "slug": "gpt-5.6-luna-fast", "instructions": "x".repeat(300_000) },
                    { "slug": "hidden-model", "visibility": "hide" }
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        let broker = signed_in_broker().await;
        let models = available_helper_models_at(
            &endpoints(&server),
            ModelHelper::Chatgpt,
            &ctx(),
            Some(&broker),
            None,
        )
        .await
        .expect("catalog");
        assert_eq!(models, vec!["gpt-5.6-luna-fast".to_string()]);
    }

    #[tokio::test]
    async fn still_bounds_catalog_response_sizes() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/backend-api/codex/models"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "models": [],
                "padding": "x".repeat(MODEL_CATALOG_MAX_BYTES)
            })))
            .mount(&server)
            .await;
        let broker = signed_in_broker().await;
        let error = available_helper_models_at(
            &endpoints(&server),
            ModelHelper::Chatgpt,
            &ctx(),
            Some(&broker),
            None,
        )
        .await
        .expect_err("too large");
        assert!(error.to_string().contains("too large"), "{error}");
    }

    #[tokio::test]
    async fn lists_direct_provider_models_with_the_key_only_in_headers() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .and(header("x-api-key", "sk-ant-secret"))
            .and(header("anthropic-version", "2023-06-01"))
            .and(query_param("limit", "1000"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{ "id": "claude-sonnet-5" }, { "type": "model" }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/models"))
            .and(header("authorization", "Bearer sk-openai-secret"))
            .respond_with(ResponseTemplate::new(401).set_body_json(json!({
                "error": { "message": "Incorrect API key provided: sk-openai-secret" }
            })))
            .mount(&server)
            .await;
        let endpoints = endpoints(&server);
        assert_eq!(
            available_direct_models_at(
                &endpoints,
                DirectModelProvider::Anthropic,
                "sk-ant-secret",
                None
            )
            .await
            .expect("anthropic"),
            vec!["claude-sonnet-5".to_string()]
        );
        let error = available_direct_models_at(
            &endpoints,
            DirectModelProvider::OpenAi,
            "sk-openai-secret",
            None,
        )
        .await
        .expect_err("rejected key");
        assert!(!error.to_string().contains("sk-openai-secret"), "{error}");
        for request in server.received_requests().await.unwrap_or_default() {
            assert!(!request.url.as_str().contains("secret"), "{}", request.url);
        }
    }
}
