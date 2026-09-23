//! Bounded JSON requests for authentication endpoints (`authJson` in
//! `internal/model-auth/vercel.ts`): no redirects, a byte cap, a timeout, and fixed error text
//! that never echoes the response.

use std::sync::LazyLock;
use std::time::Duration;

use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use futures::StreamExt;
use serde_json::Map;

use super::{ModelAuthError, ModelAuthResult};

static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
    reqwest::Client::builder()
        .user_agent(crate::http::USER_AGENT)
        .redirect(reqwest::redirect::Policy::none())
        // Authentication calls are rare; not pooling keeps a connection from outliving the
        // runtime that opened it.
        .pool_max_idle_per_host(0)
        .connect_timeout(Duration::from_secs(30))
        .build()
        .expect("reqwest client builds")
});

/// The no-redirect client authentication requests use.
pub fn auth_client() -> reqwest::Client {
    CLIENT.clone()
}

/// Default response cap (`authJson`'s `maxBytes`).
pub const AUTH_JSON_MAX_BYTES: usize = 256_000;
/// Default timeout (`authJson`'s `timeoutMs`).
pub const AUTH_JSON_TIMEOUT: Duration = Duration::from_secs(15);

/// Sends `builder` and parses a JSON object from a response no larger than `max_bytes`. A
/// non-success status without a string `error` field fails; one with it returns the object so the
/// caller can map the provider's error code.
pub async fn auth_json(
    builder: reqwest::RequestBuilder,
    max_bytes: usize,
    timeout: Duration,
    abort: Option<&CancelToken>,
) -> ModelAuthResult<Map<String, JsonValue>> {
    let work = async {
        let response = builder.timeout(timeout).send().await.map_err(|_| {
            ModelAuthError::message(
                "Could not reach the authentication provider. Check your connection and retry /login.",
            )
        })?;
        let status = response.status();
        let mut raw = Vec::new();
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|_| {
                ModelAuthError::message(
                    "The provider returned an invalid authentication response. Retry /login.",
                )
            })?;
            if raw.len() + chunk.len() > max_bytes {
                return Err(ModelAuthError::message(
                    "Authentication response was too large. Retry /login.",
                ));
            }
            raw.extend_from_slice(&chunk);
        }
        let value: JsonValue = serde_json::from_slice(&raw).map_err(|_| {
            ModelAuthError::message(
                "The provider returned an invalid authentication response. Retry /login.",
            )
        })?;
        let JsonValue::Object(object) = value else {
            return Err(ModelAuthError::message(
                "The provider returned an invalid authentication response. Retry /login.",
            ));
        };
        if !status.is_success() && !object.get("error").is_some_and(JsonValue::is_string) {
            return Err(ModelAuthError::message(format!(
                "Authentication failed ({}). Retry /login.",
                status.as_u16()
            )));
        }
        Ok(object)
    };
    match abort {
        Some(token) => tokio::select! {
            biased;
            _ = token.cancelled() => Err(ModelAuthError::Aborted("The request was cancelled.".into())),
            result = work => result,
        },
        None => work.await,
    }
}
