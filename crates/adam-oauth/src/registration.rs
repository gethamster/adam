//! RFC 7591 dynamic client registration.
//!
//! An MCP server's authorization server usually has no pre-provisioned client for a self-hosted
//! agent, so the broker registers one on first use and caches the credentials in the vault's
//! client table.

use serde::{Deserialize, Serialize};

use crate::error::OAuthError;
use crate::http_client::OAuthHttpClient;

/// The registration request the broker sends (RFC 7591 §2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientRegistrationRequest {
    pub client_name: String,
    pub redirect_uris: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grant_types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_endpoint_auth_method: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub software_id: Option<String>,
}

impl ClientRegistrationRequest {
    /// The default registration for adam's broker: an authorization-code + refresh-token public
    /// client using the stable redirect.
    pub fn new(client_name: impl Into<String>, redirect_uri: impl Into<String>) -> Self {
        Self {
            client_name: client_name.into(),
            redirect_uris: vec![redirect_uri.into()],
            grant_types: Some(vec![
                "authorization_code".to_string(),
                "refresh_token".to_string(),
            ]),
            response_types: Some(vec!["code".to_string()]),
            token_endpoint_auth_method: Some("none".to_string()),
            scope: None,
            software_id: Some("adam".to_string()),
        }
    }

    pub fn with_scope(mut self, scope: Option<Vec<String>>) -> Self {
        self.scope = scope.map(|scope| scope.join(" "));
        self
    }
}

/// The registered client (RFC 7591 §3.2.1).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredClient {
    #[serde(default)]
    pub client_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id_issued_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret_expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_client_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_access_token: Option<String>,
}

impl RegisteredClient {
    /// Whether the issued client secret has expired. `0` means "never expires" (RFC 7591).
    pub fn secret_expired(&self, now_ms: u64) -> bool {
        match self.client_secret_expires_at {
            None | Some(0) => false,
            Some(expires_at) => (expires_at as u64).saturating_mul(1_000) <= now_ms,
        }
    }
}

/// Registers a client at an RFC 7591 registration endpoint.
/// Legacy custom-client path; the caller owns DNS, proxy and redirect safety.
pub async fn register_client(
    http: &reqwest::Client,
    registration_endpoint: &str,
    request: &ClientRegistrationRequest,
) -> Result<RegisteredClient, OAuthError> {
    register_client_with_transport(
        &OAuthHttpClient::custom(http.clone()),
        registration_endpoint,
        request,
    )
    .await
}

/// Registers through validated, pinned native OAuth I/O without following redirects.
pub async fn register_client_with_transport(
    http: &OAuthHttpClient,
    registration_endpoint: &str,
    request: &ClientRegistrationRequest,
) -> Result<RegisteredClient, OAuthError> {
    let response = http
        .send(
            http.request(reqwest::Method::POST, registration_endpoint)
                .header("accept", "application/json")
                .json(request),
        )
        .await
        .map_err(|error| OAuthError::Registration(format!("{registration_endpoint}: {error}")))?;
    let status = response.status();
    let body = crate::http_client::read_text(response)
        .await
        .map_err(|error| OAuthError::Registration(format!("{registration_endpoint}: {error}")))?;
    if !status.is_success() {
        return Err(OAuthError::Registration(format!(
            "{registration_endpoint}: HTTP {} {body}",
            status.as_u16()
        )));
    }
    let registered: RegisteredClient = serde_json::from_str(&body)
        .map_err(|error| OAuthError::Registration(format!("{registration_endpoint}: {error}")))?;
    if registered.client_id.is_empty() {
        return Err(OAuthError::Registration(format!(
            "{registration_endpoint}: the response carried no client_id"
        )));
    }
    Ok(registered)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use wiremock::matchers::{body_partial_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    #[test]
    fn defaults_to_a_public_authorization_code_client() {
        let request =
            ClientRegistrationRequest::new("adam", "https://agent.example/eve/v1/oauth/callback");
        assert_eq!(
            request.redirect_uris,
            vec!["https://agent.example/eve/v1/oauth/callback"]
        );
        assert_eq!(
            request.grant_types,
            Some(vec!["authorization_code".into(), "refresh_token".into()])
        );
        assert_eq!(request.token_endpoint_auth_method.as_deref(), Some("none"));
        assert_eq!(request.software_id.as_deref(), Some("adam"));
    }

    #[test]
    fn joins_requested_scopes_with_spaces() {
        let request = ClientRegistrationRequest::new("adam", "https://agent.example/cb")
            .with_scope(Some(vec!["read".into(), "write".into()]));
        assert_eq!(request.scope.as_deref(), Some("read write"));
    }

    #[test]
    fn treats_a_zero_secret_expiry_as_never_expiring() {
        let client = RegisteredClient {
            client_secret_expires_at: Some(0),
            ..Default::default()
        };
        assert!(!client.secret_expired(u64::MAX));
        let expiring = RegisteredClient {
            client_secret_expires_at: Some(1_000),
            ..Default::default()
        };
        assert!(expiring.secret_expired(1_000_000));
        assert!(!expiring.secret_expired(999_999));
    }

    #[tokio::test]
    async fn registers_a_client_and_returns_its_credentials() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/register"))
            .and(body_partial_json(json!({ "client_name": "adam" })))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({
                "client_id": "client-1",
                "client_secret": "shh",
                "client_secret_expires_at": 0,
            })))
            .mount(&server)
            .await;

        let registered = register_client(
            &reqwest::Client::new(),
            &format!("{}/register", server.uri()),
            &ClientRegistrationRequest::new("adam", "https://agent.example/cb"),
        )
        .await
        .expect("registered");
        assert_eq!(registered.client_id, "client-1");
        assert_eq!(registered.client_secret.as_deref(), Some("shh"));
    }

    #[tokio::test]
    async fn surfaces_a_registration_rejection_with_its_body() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/register"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": "invalid_redirect_uri",
            })))
            .mount(&server)
            .await;

        let error = register_client(
            &reqwest::Client::new(),
            &format!("{}/register", server.uri()),
            &ClientRegistrationRequest::new("adam", "https://agent.example/cb"),
        )
        .await
        .expect_err("rejected");
        assert!(error.to_string().contains("HTTP 400"), "{error}");
        assert!(
            error.to_string().contains("invalid_redirect_uri"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rejects_a_response_without_a_client_id() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/register"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({ "client_secret": "s" })))
            .mount(&server)
            .await;

        let error = register_client(
            &reqwest::Client::new(),
            &format!("{}/register", server.uri()),
            &ClientRegistrationRequest::new("adam", "https://agent.example/cb"),
        )
        .await
        .expect_err("rejected");
        assert!(error.to_string().contains("no client_id"), "{error}");
    }
}
