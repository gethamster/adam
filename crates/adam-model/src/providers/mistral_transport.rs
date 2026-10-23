//! Bounds and privacy apply only at the additive native Mistral boundary.
use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use futures::StreamExt;
use serde_json::json;

use crate::{ModelError, ModelResult};

const ERROR_BODY_LIMIT: usize = 64 * 1024;

pub(super) async fn project_response(
    response: reqwest::Response,
    abort: Option<&CancelToken>,
) -> ModelResult<reqwest::Response> {
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(ModelError::Aborted);
    }
    let status = response.status().as_u16();
    if response.status().is_success() {
        return Ok(response);
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    loop {
        let next = match abort {
            Some(token) => tokio::select! {
                biased;
                _ = token.cancelled() => return Err(ModelError::Aborted),
                next = stream.next() => next,
            },
            None => stream.next().await,
        };
        match next {
            Some(Ok(chunk)) if chunk.len() <= ERROR_BODY_LIMIT.saturating_sub(bytes.len()) => {
                bytes.extend_from_slice(&chunk);
            }
            Some(_) => {
                // An oversized or broken body cannot change the already received status.
                bytes.clear();
                break;
            }
            None => break,
        }
    }
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(ModelError::Aborted);
    }
    let data = serde_json::from_slice::<JsonValue>(&bytes)
        .ok()
        .and_then(|value| {
            if !matches!(value["type"].as_str(), Some("error" | "response.failed")) {
                return None;
            }
            let error = if value["type"] == "response.failed" {
                &value["response"]["error"]
            } else {
                value.get("error").unwrap_or(&value)
            };
            // Preserve EXACTLY the generic retry classifier, without echoing arbitrary server data
            // (which may contain a resolved Source credential, private prompt or terminal escapes).
            let quota =
                error["code"] == "insufficient_quota" || error["type"] == "insufficient_quota";
            Some(if quota {
                json!({"type":"error","error":{"code":"insufficient_quota"}})
            } else {
                json!({"type":"error"})
            })
        });
    Err(ModelError::ApiCall {
        retryable: None,
        provider: "mistral.chat".into(),
        status,
        message: format!("Mistral API request failed with HTTP {status}."),
        body: String::new(),
        data,
    })
}
