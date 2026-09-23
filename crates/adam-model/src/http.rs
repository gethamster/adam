//! Shared HTTP plumbing: the reqwest client, request building and error projection.

use std::sync::LazyLock;
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use futures::StreamExt;

use crate::error::{ModelError, ModelResult};

const RESPONSE_BODY_SNIPPET_LIMIT: usize = 1_000;

/// User-Agent product token sent on every model request (`internal/user-agent.ts`).
pub const USER_AGENT: &str = concat!("eve/", env!("CARGO_PKG_VERSION"));

static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .connect_timeout(Duration::from_secs(30))
        .build()
        .expect("reqwest client builds")
});

/// The process-wide HTTP client.
pub fn client() -> reqwest::Client {
    CLIENT.clone()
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
