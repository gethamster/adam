//! OAuth token projections and persisted authorization-server binding checks.
use crate::{
    broker::ProviderEndpoints,
    error::OAuthError,
    vault::{AuthorizationServerBinding, StoredToken},
};
use adam_protocol::JsonValue;
use oauth2::TokenResponse;

pub(crate) fn server_binding(endpoints: &ProviderEndpoints) -> AuthorizationServerBinding {
    AuthorizationServerBinding {
        issuer: endpoints.issuer.clone(),
        token_endpoint: endpoints.token_endpoint.clone(),
    }
}

pub(crate) fn assert_server_binding(
    binding: &AuthorizationServerBinding,
    endpoints: &ProviderEndpoints,
) -> Result<(), OAuthError> {
    if binding.issuer != endpoints.issuer {
        return Err(OAuthError::AuthorizationServerMismatch {
            expected: binding.issuer.clone(),
            actual: endpoints.issuer.clone(),
        });
    }
    if binding.token_endpoint != endpoints.token_endpoint {
        return Err(OAuthError::AuthorizationServerMismatch {
            expected: binding.token_endpoint.clone(),
            actual: endpoints.token_endpoint.clone(),
        });
    }
    Ok(())
}

/// Projects an `oauth2` token response into a [`StoredToken`].
pub fn stored_token_from_oauth2(
    response: &oauth2::basic::BasicTokenResponse,
    now_ms: u64,
) -> StoredToken {
    StoredToken {
        authorization_server: None,
        access_token: response.access_token().secret().clone(),
        refresh_token: response.refresh_token().map(|token| token.secret().clone()),
        expires_at: response
            .expires_in()
            .map(|expires_in| now_ms + expires_in.as_millis() as u64),
        scope: response.scopes().map(|scopes| {
            scopes
                .iter()
                .map(|scope| scope.to_string())
                .collect::<Vec<_>>()
                .join(" ")
        }),
        provider_subject: None,
        token_type: Some("Bearer".into()),
    }
}

/// Projects a raw token-endpoint JSON body into a [`StoredToken`] (the device-code path).
pub fn stored_token_from_response(
    value: &JsonValue,
    now_ms: u64,
) -> Result<StoredToken, OAuthError> {
    let Some(access_token) = value.get("access_token").and_then(JsonValue::as_str) else {
        return Err(OAuthError::Token(
            "the token response carried no access_token".into(),
        ));
    };
    Ok(StoredToken {
        authorization_server: None,
        access_token: access_token.to_string(),
        refresh_token: value
            .get("refresh_token")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        expires_at: value
            .get("expires_in")
            .and_then(JsonValue::as_u64)
            .map(|expires_in| now_ms + expires_in * 1_000),
        scope: value
            .get("scope")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        provider_subject: value
            .get("sub")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        token_type: value
            .get("token_type")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

/// Formats an absolute millisecond timestamp as the ISO-8601 string challenges carry.
pub fn to_iso8601(timestamp_ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(timestamp_ms as i64)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp_millis(0).expect("the epoch"))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
