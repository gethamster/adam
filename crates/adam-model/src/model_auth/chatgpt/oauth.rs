//! The ChatGPT OAuth token exchange (`public/models/openai/chatgpt/oauth.ts`).

use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use futures::StreamExt;

use super::auth::{
    extract_codex_account_id_from_token, extract_codex_account_label_from_token,
    read_codex_jwt_expiration_ms,
};
use crate::model_auth::http_json::auth_client;
use crate::model_auth::{ModelAuthError, ModelAuthResult};

/// OpenAI's ChatGPT OAuth issuer.
pub const CHATGPT_ISSUER: &str = "https://auth.openai.com";
/// OpenAI's public OAuth client (also used by `codex` and `opencode`); no client secret.
pub const CHATGPT_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
/// Where a user re-establishes the subscription login.
pub const CHATGPT_LOGIN_HINT: &str =
    "Open `/model` in `adam dev` and select ChatGPT subscription to sign in.";

const MAX_RESPONSE_BYTES: usize = 64 * 1024;

/// The persisted part of a ChatGPT session (`ChatGptRefreshCredentials`).
#[derive(Clone, PartialEq, Eq)]
pub struct ChatGptRefreshCredentials {
    pub refresh_token: String,
    pub account_id: Option<String>,
    pub account_label: Option<String>,
}

/// A live ChatGPT session (`ChatGptCredentials`).
#[derive(Clone, PartialEq, Eq)]
pub struct ChatGptCredentials {
    pub access_token: String,
    pub refresh_token: String,
    /// Absolute expiry in milliseconds since the Unix epoch.
    pub expires_at: u64,
    pub account_id: Option<String>,
    pub account_label: Option<String>,
}

impl ChatGptCredentials {
    /// The refresh-only projection.
    pub fn refresh(&self) -> ChatGptRefreshCredentials {
        ChatGptRefreshCredentials {
            refresh_token: self.refresh_token.clone(),
            account_id: self.account_id.clone(),
            account_label: self.account_label.clone(),
        }
    }
}

impl std::fmt::Debug for ChatGptCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatGptCredentials")
            .field("expires_at", &self.expires_at)
            .field("account_id", &self.account_id)
            .field("account_label", &self.account_label)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ChatGptRefreshCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatGptRefreshCredentials")
            .field("account_id", &self.account_id)
            .field("account_label", &self.account_label)
            .finish_non_exhaustive()
    }
}

/// Options of [`request_chatgpt_tokens`].
#[derive(Clone, Default)]
pub struct ChatGptTokenRequest<'a> {
    /// The token endpoint; defaults to `{CHATGPT_ISSUER}/oauth/token`.
    pub token_url: Option<&'a str>,
    /// The session being refreshed; a rejected refresh then means "sign in again".
    pub previous: Option<ChatGptRefreshCredentials>,
    /// Milliseconds since the Unix epoch.
    pub now_ms: Option<u64>,
    pub abort: Option<&'a CancelToken>,
}

fn invalid_response() -> ModelAuthError {
    ModelAuthError::message(
        "ChatGPT authentication returned an invalid response. Retry from /login.",
    )
}

/// `requestChatGptTokens`: posts `parameters` (plus the client id) to the token endpoint and
/// returns a session, keeping the previous refresh token and account when not rotated. Errors
/// never include the response body or a network error's text.
pub async fn request_chatgpt_tokens(
    parameters: &[(&str, &str)],
    options: ChatGptTokenRequest<'_>,
) -> ModelAuthResult<ChatGptCredentials> {
    let default_url = format!("{CHATGPT_ISSUER}/oauth/token");
    let url = options.token_url.unwrap_or(&default_url);
    let mut form: Vec<(&str, &str)> = vec![("client_id", CHATGPT_CLIENT_ID)];
    form.extend_from_slice(parameters);
    let work = async {
        let response = auth_client()
            .post(url)
            .timeout(Duration::from_secs(30))
            .form(&form)
            .send()
            .await
            .map_err(|_| {
                ModelAuthError::message(
                    "Could not reach ChatGPT authentication. Check your connection and retry.",
                )
            })?;
        let status = response.status();
        if !status.is_success() {
            if options.previous.is_some() && matches!(status.as_u16(), 400 | 401 | 403) {
                return Err(ModelAuthError::ChatGptSignInRequired);
            }
            return Err(ModelAuthError::message(format!(
                "ChatGPT authentication failed (HTTP {}). Retry sign-in from /login.",
                status.as_u16()
            )));
        }
        let mut raw = Vec::new();
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|_| invalid_response())?;
            if raw.len() + chunk.len() > MAX_RESPONSE_BYTES {
                return Err(invalid_response());
            }
            raw.extend_from_slice(&chunk);
        }
        let value: JsonValue = serde_json::from_slice(&raw).map_err(|_| invalid_response())?;
        Ok(value)
    };
    let value = match options.abort {
        Some(token) => tokio::select! {
            biased;
            _ = token.cancelled() => {
                return Err(ModelAuthError::Aborted("ChatGPT sign-in was cancelled.".into()));
            }
            value = work => value?,
        },
        None => work.await?,
    };
    let unusable = || {
        ModelAuthError::message(
            "ChatGPT authentication did not return a usable session. Retry sign-in from /login.",
        )
    };
    let object = value.as_object().ok_or_else(unusable)?;
    let access_token = object
        .get("access_token")
        .and_then(JsonValue::as_str)
        .filter(|token| !token.is_empty())
        .ok_or_else(unusable)?
        .to_string();
    let previous = options.previous.as_ref();
    let refresh_token = object
        .get("refresh_token")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .or_else(|| previous.map(|previous| previous.refresh_token.clone()))
        .filter(|token| !token.is_empty())
        .ok_or_else(unusable)?;
    let id_token = object.get("id_token").and_then(JsonValue::as_str);
    let account_id = extract_codex_account_id_from_token(id_token)
        .or_else(|| extract_codex_account_id_from_token(Some(&access_token)))
        .or_else(|| previous.and_then(|previous| previous.account_id.clone()));
    let account_label = extract_codex_account_label_from_token(id_token)
        .or_else(|| extract_codex_account_label_from_token(Some(&access_token)))
        .or_else(|| previous.and_then(|previous| previous.account_label.clone()));
    let now = options
        .now_ms
        .unwrap_or_else(crate::model_auth::vercel::now_ms);
    let expires_at = match object
        .get("expires_in")
        .and_then(JsonValue::as_f64)
        .filter(|seconds| seconds.is_finite() && *seconds > 0.0)
    {
        Some(seconds) => now + (seconds * 1000.0) as u64,
        None => read_codex_jwt_expiration_ms(Some(&access_token)).unwrap_or(now + 3_600_000),
    };
    if expires_at <= now {
        return Err(ModelAuthError::message(
            "ChatGPT authentication returned an expired session. Retry sign-in from /login.",
        ));
    }
    Ok(ChatGptCredentials {
        access_token,
        refresh_token,
        expires_at,
        account_id,
        account_label,
    })
}

#[cfg(test)]
mod tests {
    //! Port of `public/models/openai/chatgpt/oauth.test.ts`.

    use serde_json::json;
    use wiremock::matchers::{body_string, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::super::auth::create_unsigned_jwt;
    use super::*;

    async fn server(template: ResponseTemplate) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .respond_with(template)
            .mount(&server)
            .await;
        server
    }

    fn url(server: &MockServer) -> String {
        format!("{}/oauth/token", server.uri())
    }

    /// "exchanges a PKCE code and retains account identity from the ID token"
    #[tokio::test]
    async fn exchanges_a_pkce_code_and_retains_account_identity_from_the_id_token() {
        let server = MockServer::start().await;
        let expected_body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs([
                ("client_id", CHATGPT_CLIENT_ID),
                ("grant_type", "authorization_code"),
                ("code", "code"),
                ("code_verifier", "verifier"),
                ("redirect_uri", "http://localhost:1455/auth/callback"),
            ])
            .finish();
        Mock::given(method("POST"))
            .and(path("/oauth/token"))
            .and(body_string(expected_body))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "access_token": "access",
                "refresh_token": "refresh",
                "expires_in": 3600,
                "id_token": create_unsigned_jwt(&json!({
                    "email": "alice@example.com",
                    "https://api.openai.com/auth": { "chatgpt_account_id": "acct-1" },
                })),
            })))
            .expect(1)
            .mount(&server)
            .await;
        let credentials = request_chatgpt_tokens(
            &[
                ("grant_type", "authorization_code"),
                ("code", "code"),
                ("code_verifier", "verifier"),
                ("redirect_uri", "http://localhost:1455/auth/callback"),
            ],
            ChatGptTokenRequest {
                token_url: Some(&url(&server)),
                now_ms: Some(1000),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            credentials,
            ChatGptCredentials {
                access_token: "access".into(),
                refresh_token: "refresh".into(),
                expires_at: 3_601_000,
                account_id: Some("acct-1".into()),
                account_label: Some("alice@example.com".into()),
            }
        );
    }

    /// "keeps the refresh token when the provider does not rotate it"
    #[tokio::test]
    async fn keeps_the_refresh_token_when_the_provider_does_not_rotate_it() {
        let server = server(
            ResponseTemplate::new(200)
                .set_body_json(json!({ "access_token": "new", "expires_in": 3600 })),
        )
        .await;
        let credentials = request_chatgpt_tokens(
            &[("grant_type", "refresh_token"), ("refresh_token", "keep")],
            ChatGptTokenRequest {
                token_url: Some(&url(&server)),
                previous: Some(ChatGptRefreshCredentials {
                    refresh_token: "keep".into(),
                    account_id: Some("acct-1".into()),
                    account_label: None,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(credentials.refresh_token, "keep");
        assert_eq!(credentials.account_id.as_deref(), Some("acct-1"));
    }

    /// "rejects incomplete credentials"
    #[tokio::test]
    async fn rejects_incomplete_credentials() {
        for body in [
            json!({}),
            json!({ "access_token": "access" }),
            json!({ "access_token": "", "refresh_token": "refresh" }),
        ] {
            let server = server(ResponseTemplate::new(200).set_body_json(body)).await;
            let error = request_chatgpt_tokens(
                &[],
                ChatGptTokenRequest {
                    token_url: Some(&url(&server)),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("usable session"), "{error}");
        }
    }

    /// "does not expose response bodies or network errors"
    #[tokio::test]
    async fn does_not_expose_response_bodies_or_network_errors() {
        let server = server(ResponseTemplate::new(500).set_body_string("secret")).await;
        let error = request_chatgpt_tokens(
            &[],
            ChatGptTokenRequest {
                token_url: Some(&url(&server)),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(!error.to_string().contains("secret"));
        let error = request_chatgpt_tokens(
            &[],
            ChatGptTokenRequest {
                token_url: Some("http://127.0.0.1:9/secret"),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(!error.to_string().contains("secret"));
    }

    /// "rejects malformed or oversized responses without disclosing them"
    #[tokio::test]
    async fn rejects_malformed_or_oversized_responses_without_disclosing_them() {
        for body in ["secret-token".to_string(), "x".repeat(65 * 1024)] {
            let server = server(ResponseTemplate::new(200).set_body_string(body)).await;
            let error = request_chatgpt_tokens(
                &[],
                ChatGptTokenRequest {
                    token_url: Some(&url(&server)),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("invalid response"), "{error}");
            assert!(!error.to_string().contains("secret-token"));
        }
    }

    /// "preserves caller cancellation"
    #[tokio::test]
    async fn preserves_caller_cancellation() {
        let token = CancelToken::new();
        token.cancel();
        let error = request_chatgpt_tokens(
            &[],
            ChatGptTokenRequest {
                token_url: Some("http://127.0.0.1:9/oauth/token"),
                abort: Some(&token),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ModelAuthError::Aborted(_)), "{error}");
    }
}
