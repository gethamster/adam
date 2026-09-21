//! Small shared helpers for the session-timeout eval.

use adam_client::transport::Method;
use adam_evals::{EvalAbort, EvalTargetHandle};
use adam_protocol::JsonValue;

/// POSTs a JSON body to `path` and parses the JSON response body, alongside its status code.
pub async fn post_json(
    target: &EvalTargetHandle,
    path: &str,
    body: JsonValue,
) -> Result<(u16, JsonValue), EvalAbort> {
    let bytes = bytes::Bytes::from(serde_json::to_vec(&body)?);
    let response = target.fetch(path, Method::Post, Some(bytes)).await?;
    let status = response.status;
    let text = response.text().await?;
    let parsed = serde_json::from_str(&text).unwrap_or(JsonValue::Null);
    Ok((status, parsed))
}

/// A fresh random id for channel-local continuation tokens (eve's `crypto.randomUUID()`).
pub fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}
