//! Bounded, cancellable JSON completion bodies, shared by native HTTP adapters.
use crate::{ModelError, ModelResult};
use adam_definitions::context::CancelToken;
use adam_protocol::JsonValue;
use futures::StreamExt;

const MAX_JSON_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

pub(super) async fn read(
    provider: &str,
    response: reqwest::Response,
    abort: Option<&CancelToken>,
) -> ModelResult<JsonValue> {
    let mut stream = crate::http::body_stream(provider, response);
    let mut bytes = Vec::new();
    loop {
        let next = match abort {
            Some(token) => {
                tokio::select! {next=stream.next()=>next,_=token.cancelled()=>return Err(ModelError::Aborted)}
            }
            None => stream.next().await,
        };
        let Some(chunk) = next else { break };
        let chunk = chunk?;
        if chunk.len() > MAX_JSON_RESPONSE_BYTES.saturating_sub(bytes.len()) {
            return Err(invalid(
                provider,
                "JSON completion exceeds the response size limit.",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| invalid(provider, "Invalid JSON completion response."))
}
fn invalid(provider: &str, message: &str) -> ModelError {
    ModelError::Parse {
        provider: provider.into(),
        message: message.into(),
    }
}
