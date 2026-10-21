//! The device authorization grant (RFC 8628), for inputs with no browser.
//!
//! The broker surfaces the verification URL and user code on the authorization challenge, then
//! polls the token endpoint. Polling is driven by the caller (one [`poll_device_token`] per
//! tick) so the library never sleeps: a workflow body owns its own timing.

use serde::{Deserialize, Serialize};

use crate::error::OAuthError;
use crate::http_client::OAuthHttpClient;
use crate::vault::StoredToken;

/// RFC 8628 §3.2 device authorization response.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceAuthorization {
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_uri_complete: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_in: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval: Option<u64>,
}

impl DeviceAuthorization {
    /// The URL to show the user: the pre-filled one when the provider offers it.
    pub fn display_url(&self) -> &str {
        self.verification_uri_complete
            .as_deref()
            .unwrap_or(&self.verification_uri)
    }

    /// The poll interval in milliseconds; RFC 8628 defaults to five seconds.
    pub fn interval_ms(&self) -> u64 {
        self.interval.unwrap_or(5) * 1_000
    }

    /// Absolute expiry in milliseconds, given "now".
    pub fn expires_at_ms(&self, now_ms: u64) -> Option<u64> {
        self.expires_in
            .map(|expires_in| now_ms + expires_in * 1_000)
    }
}

/// The outcome of one poll of the token endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DevicePollOutcome {
    /// The user approved: the credential is ready.
    Token(Box<StoredToken>),
    /// Still waiting; poll again after the interval.
    Pending,
    /// Poll too fast: increase the interval by five seconds (RFC 8628 §3.5).
    SlowDown,
    /// The user declined. Terminal.
    Denied,
    /// The device code expired. Terminal.
    Expired,
}

/// Starts a device authorization.
/// Legacy custom-client path; the caller owns DNS, proxy and redirect safety.
pub async fn request_device_code(
    http: &reqwest::Client,
    device_authorization_endpoint: &str,
    client_id: &str,
    scopes: &[String],
) -> Result<DeviceAuthorization, OAuthError> {
    request_device_code_with_transport(
        &OAuthHttpClient::custom(http.clone()),
        device_authorization_endpoint,
        client_id,
        scopes,
    )
    .await
}

/// Executes through policy-owned OAuth I/O; credential POSTs cannot redirect.
pub async fn request_device_code_with_transport(
    http: &OAuthHttpClient,
    device_authorization_endpoint: &str,
    client_id: &str,
    scopes: &[String],
) -> Result<DeviceAuthorization, OAuthError> {
    let mut form = vec![("client_id", client_id.to_string())];
    if !scopes.is_empty() {
        form.push(("scope", scopes.join(" ")));
    }
    let response = http
        .send(
            http.request(reqwest::Method::POST, device_authorization_endpoint)
                .header("accept", "application/json")
                .form(&form),
        )
        .await
        .map_err(|error| OAuthError::Token(format!("{device_authorization_endpoint}: {error}")))?;
    let status = response.status();
    let body = crate::http_client::read_text(response)
        .await
        .map_err(|error| OAuthError::Token(error.to_string()))?;
    if !status.is_success() {
        return Err(OAuthError::Token(format!(
            "{device_authorization_endpoint}: HTTP {} {body}",
            status.as_u16()
        )));
    }
    serde_json::from_str(&body).map_err(|error| {
        OAuthError::Token(format!("{device_authorization_endpoint}: {error}: {body}"))
    })
}

/// Polls the token endpoint once for a device code.
/// Legacy custom-client path; the caller owns DNS, proxy and redirect safety.
pub async fn poll_device_token(
    http: &reqwest::Client,
    token_endpoint: &str,
    client_id: &str,
    device_code: &str,
    now_ms: u64,
) -> Result<DevicePollOutcome, OAuthError> {
    poll_device_token_with_transport(
        &OAuthHttpClient::custom(http.clone()),
        token_endpoint,
        client_id,
        device_code,
        now_ms,
    )
    .await
}

/// Executes through policy-owned OAuth I/O; credential POSTs cannot redirect.
pub async fn poll_device_token_with_transport(
    http: &OAuthHttpClient,
    token_endpoint: &str,
    client_id: &str,
    device_code: &str,
    now_ms: u64,
) -> Result<DevicePollOutcome, OAuthError> {
    let form = [
        (
            "grant_type",
            "urn:ietf:params:oauth:grant-type:device_code".to_string(),
        ),
        ("device_code", device_code.to_string()),
        ("client_id", client_id.to_string()),
    ];
    let response = http
        .send(
            http.request(reqwest::Method::POST, token_endpoint)
                .header("accept", "application/json")
                .form(&form),
        )
        .await
        .map_err(|error| OAuthError::Token(format!("{token_endpoint}: {error}")))?;
    let status = response.status();
    let body = crate::http_client::read_text(response)
        .await
        .map_err(|error| OAuthError::Token(error.to_string()))?;
    let value: serde_json::Value = serde_json::from_str(&body)
        .map_err(|error| OAuthError::Token(format!("{token_endpoint}: {error}: {body}")))?;

    if status.is_success() {
        return Ok(DevicePollOutcome::Token(Box::new(
            crate::broker::stored_token_from_response(&value, now_ms)?,
        )));
    }
    match value.get("error").and_then(serde_json::Value::as_str) {
        Some("authorization_pending") => Ok(DevicePollOutcome::Pending),
        Some("slow_down") => Ok(DevicePollOutcome::SlowDown),
        Some("access_denied") => Ok(DevicePollOutcome::Denied),
        Some("expired_token") => Ok(DevicePollOutcome::Expired),
        Some(error) => Err(OAuthError::Provider {
            error: error.to_string(),
            description: value
                .get("error_description")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string),
        }),
        None => Err(OAuthError::Token(format!(
            "{token_endpoint}: HTTP {} {body}",
            status.as_u16()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    fn authorization() -> DeviceAuthorization {
        DeviceAuthorization {
            device_code: "device-1".into(),
            user_code: "WDJB-MJHT".into(),
            verification_uri: "https://idp.example/device".into(),
            verification_uri_complete: None,
            expires_in: Some(1_800),
            interval: None,
        }
    }

    #[test]
    fn prefers_the_pre_filled_verification_url() {
        assert_eq!(authorization().display_url(), "https://idp.example/device");
        let complete = DeviceAuthorization {
            verification_uri_complete: Some("https://idp.example/device?user_code=WDJB".into()),
            ..authorization()
        };
        assert_eq!(
            complete.display_url(),
            "https://idp.example/device?user_code=WDJB"
        );
    }

    #[test]
    fn defaults_the_poll_interval_to_five_seconds() {
        assert_eq!(authorization().interval_ms(), 5_000);
        assert_eq!(
            DeviceAuthorization {
                interval: Some(2),
                ..authorization()
            }
            .interval_ms(),
            2_000
        );
    }

    #[test]
    fn computes_an_absolute_expiry() {
        assert_eq!(authorization().expires_at_ms(1_000), Some(1_801_000));
        assert_eq!(
            DeviceAuthorization {
                expires_in: None,
                ..authorization()
            }
            .expires_at_ms(1_000),
            None
        );
    }

    #[tokio::test]
    async fn starts_a_device_authorization() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/device"))
            .and(body_string_contains("client_id=client-1"))
            .and(body_string_contains("scope=read+write"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "device_code": "device-1",
                "user_code": "WDJB-MJHT",
                "verification_uri": "https://idp.example/device",
                "expires_in": 1800,
                "interval": 5,
            })))
            .mount(&server)
            .await;

        let authorization = request_device_code(
            &reqwest::Client::new(),
            &format!("{}/device", server.uri()),
            "client-1",
            &["read".to_string(), "write".to_string()],
        )
        .await
        .expect("a device authorization");
        assert_eq!(authorization.user_code, "WDJB-MJHT");
        assert_eq!(authorization.interval_ms(), 5_000);
    }

    async fn poll_with(body: serde_json::Value, status: u16) -> DevicePollOutcome {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(status).set_body_json(body))
            .mount(&server)
            .await;
        poll_device_token(
            &reqwest::Client::new(),
            &format!("{}/token", server.uri()),
            "client-1",
            "device-1",
            1_000,
        )
        .await
        .expect("an outcome")
    }

    #[tokio::test]
    async fn reports_an_approved_device_authorization() {
        let outcome = poll_with(
            json!({ "access_token": "at", "token_type": "Bearer", "expires_in": 60 }),
            200,
        )
        .await;
        let DevicePollOutcome::Token(token) = outcome else {
            panic!("a token");
        };
        assert_eq!(token.access_token, "at");
        assert_eq!(token.expires_at, Some(61_000));
    }

    #[tokio::test]
    async fn maps_every_rfc_8628_polling_error() {
        assert_eq!(
            poll_with(json!({ "error": "authorization_pending" }), 400).await,
            DevicePollOutcome::Pending
        );
        assert_eq!(
            poll_with(json!({ "error": "slow_down" }), 400).await,
            DevicePollOutcome::SlowDown
        );
        assert_eq!(
            poll_with(json!({ "error": "access_denied" }), 400).await,
            DevicePollOutcome::Denied
        );
        assert_eq!(
            poll_with(json!({ "error": "expired_token" }), 400).await,
            DevicePollOutcome::Expired
        );
    }

    #[tokio::test]
    async fn surfaces_an_unexpected_provider_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": "invalid_client",
                "error_description": "unknown client",
            })))
            .mount(&server)
            .await;
        let error = poll_device_token(
            &reqwest::Client::new(),
            &format!("{}/token", server.uri()),
            "client-1",
            "device-1",
            0,
        )
        .await
        .expect_err("rejected");
        assert!(error.to_string().contains("invalid_client"), "{error}");
        assert!(error.to_string().contains("unknown client"), "{error}");
    }
}
