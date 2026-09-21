//! Small shared helpers for the `cancellation/*.eval.rs` evals (eve's inline `postJson` /
//! `EveEvalTargetHandle` usage, repeated per eval file there).

use adam_client::transport::Method;
use adam_evals::{EvalAbort, EvalTargetHandle, ValueMatcher};
use adam_protocol::JsonValue;

/// A fresh random id for channel-local continuation tokens (eve's `crypto.randomUUID()`).
pub fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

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

/// Matches an `actions.requested` event whose `actions` array contains a pending tool call named
/// `tool_name` (eve's inline `actions.some((action) => action.kind === "tool-call" &&
/// action.toolName === TOOL_NAME)`).
pub fn actions_requested_matcher(tool_name: &'static str) -> ValueMatcher {
    ValueMatcher::object([(
        "actions",
        ValueMatcher::predicate(move |value| {
            value
                .and_then(JsonValue::as_array)
                .is_some_and(|actions| {
                    actions.iter().any(|action| {
                        action.get("kind").and_then(JsonValue::as_str) == Some("tool-call")
                            && action.get("toolName").and_then(JsonValue::as_str)
                                == Some(tool_name)
                    })
                })
        }),
    )])
}
