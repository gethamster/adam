//! Shared HTTP plumbing: the reqwest client, request building and error projection.

/// Bounded HTTPS requests to untrusted public destinations, with pinned DNS and redirect checks.
pub mod public_url;

use std::sync::LazyLock;
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use futures::StreamExt;

use crate::error::{ModelError, ModelResult};

const RESPONSE_BODY_SNIPPET_LIMIT: usize = 1_000;

/// User-Agent product token sent on every model request (`internal/user-agent.ts`).
pub const USER_AGENT: &str = concat!("eve/", env!("CARGO_PKG_VERSION"));

/// Appends [`USER_AGENT`] to an existing `User-Agent` header value without discarding it, joining
/// per RFC 9110's `product *( RWS ( product / comment ) )` grammar (`internal/user-agent.ts`'s
/// `appendUserAgentProduct`). Skips the append when the product is already present as a
/// whitespace-delimited token, so wrapping twice does not duplicate it.
///
/// eve's `withPackageUserAgent()` wraps a `fetch` implementation around this so every outbound
/// request (sandbox, gateway) carries the token whether or not the caller already set one; adam
/// always builds its request through [`client()`], which sets [`USER_AGENT`] as the reqwest
/// client default, so there is no equivalent wrap-an-arbitrary-fetch seam to port
/// (`internal/user-agent.test.ts` "delegates to globalThis.fetch when no inner fetch is
/// supplied" is adapted for the same reason).
pub fn append_user_agent_product(existing: Option<&str>) -> String {
    let existing = existing.unwrap_or_default();
    if existing.split_whitespace().any(|token| token == USER_AGENT) {
        return existing.to_string();
    }
    [existing, USER_AGENT]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(Duration::from_secs(30))
        .build()
        .expect("reqwest client builds")
});

/// The process-wide HTTP client for unauthenticated requests. Credential-bearing or
/// conversation requests must use [`credential_client`].
pub fn client() -> reqwest::Client {
    CLIENT.clone()
}

static CREDENTIAL_CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(Duration::from_secs(30))
        // Redirects can retain custom API-key headers and forward private POST bodies.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("credential-bearing model HTTP client builds")
});

/// Pooled client for model credentials and private conversation requests.
/// Callers configure the final endpoint; redirects become HTTP failures.
pub fn credential_client() -> reqwest::Client {
    CREDENTIAL_CLIENT.clone()
}

/// Sends a JSON request and projects failures into [`ModelError`].
pub async fn send_json(
    provider: &str,
    builder: reqwest::RequestBuilder,
    abort: Option<&CancelToken>,
) -> ModelResult<reqwest::Response> {
    let response = send_raw(provider, builder, abort).await?;
    project_response(provider, response).await
}

/// Sends a request without projecting a non-success status, so a caller can inspect a `401`
/// before deciding to replay (`internal/model-auth/transport.ts`).
pub async fn send_raw(
    provider: &str,
    builder: reqwest::RequestBuilder,
    abort: Option<&CancelToken>,
) -> ModelResult<reqwest::Response> {
    let send = builder.send();
    let response = match abort {
        Some(token) => {
            tokio::select! {
                response = send => response,
                _ = token.cancelled() => return Err(ModelError::Aborted),
            }
        }
        None => send.await,
    };
    response.map_err(|error| ModelError::Network {
        provider: provider.to_string(),
        message: error.to_string(),
    })
}

/// Passes a success response through and projects any other status into [`ModelError`].
pub async fn project_response(
    provider: &str,
    response: reqwest::Response,
) -> ModelResult<reqwest::Response> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = response.text().await.unwrap_or_default();
    Err(api_error(provider, status.as_u16(), &body))
}

/// Builds the API error for a failed response body.
pub fn api_error(provider: &str, status: u16, body: &str) -> ModelError {
    let data: Option<JsonValue> = serde_json::from_str(body).ok();
    let message = data
        .as_ref()
        .and_then(extract_error_message)
        .unwrap_or_else(|| {
            if body.trim().is_empty() {
                format!("HTTP {status}")
            } else {
                truncate(body.trim(), 800)
            }
        });
    ModelError::ApiCall {
        retryable: None,
        provider: provider.to_string(),
        status,
        message,
        body: truncate(body, RESPONSE_BODY_SNIPPET_LIMIT),
        data,
    }
}

/// `error.message`, `error` (string), or `message` from a provider error body.
pub fn extract_error_message(value: &JsonValue) -> Option<String> {
    let error = value.get("error")?;
    if let Some(text) = error.as_str() {
        return Some(text.to_string());
    }
    error
        .get("message")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .or_else(|| {
            value
                .get("message")
                .and_then(JsonValue::as_str)
                .map(str::to_string)
        })
}

/// Reads the response body as a byte stream, projecting transport errors.
pub fn body_stream(
    provider: &str,
    response: reqwest::Response,
) -> impl futures::Stream<Item = Result<bytes::Bytes, ModelError>> + Send + 'static {
    let provider = provider.to_string();
    response.bytes_stream().map(move |chunk| {
        chunk.map_err(|error| ModelError::Network {
            provider: provider.clone(),
            message: error.to_string(),
        })
    })
}

pub fn truncate(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_string();
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `internal/user-agent.test.ts` "appends the eve token to an existing user-agent".
    #[test]
    fn appends_the_eve_token_to_an_existing_user_agent() {
        assert_eq!(
            append_user_agent_product(Some("vercel/sandbox/2.2.0")),
            format!("vercel/sandbox/2.2.0 {USER_AGENT}")
        );
    }

    /// `internal/user-agent.test.ts` "sets the eve token as the user-agent when none is present".
    #[test]
    fn sets_the_eve_token_as_the_user_agent_when_none_is_present() {
        assert_eq!(append_user_agent_product(None), USER_AGENT);
    }

    /// `internal/user-agent.test.ts` "does not append the token twice".
    #[test]
    fn does_not_append_the_token_twice() {
        let once = append_user_agent_product(None);
        assert_eq!(append_user_agent_product(Some(&once)), USER_AGENT);
    }
}
