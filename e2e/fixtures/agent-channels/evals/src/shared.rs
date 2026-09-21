//! Shared helper for custom-channel evals: POSTs a JSON body and parses the JSON response
//! (`evals/custom-channels/shared.ts`'s `postChannel`).

use adam_client::transport::Method;
use adam_evals::{EvalAbort, EvalTargetHandle};
use adam_protocol::JsonValue;

pub async fn post_channel(
    target: &EvalTargetHandle,
    path: &str,
    body: JsonValue,
) -> Result<JsonValue, EvalAbort> {
    let bytes = bytes::Bytes::from(serde_json::to_vec(&body)?);
    let response = target.fetch(path, Method::Post, Some(bytes)).await?;
    let status = response.status;
    let text = response.text().await?;
    if !(200..300).contains(&status) {
        return Err(EvalAbort::failed(format!(
            "POST {path} failed ({status}): {text}"
        )));
    }
    let parsed: JsonValue = serde_json::from_str(&text)?;
    Ok(parsed)
}
