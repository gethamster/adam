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
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(ModelError::Aborted);
    }
    let mut stream = crate::http::body_stream(provider, response);
    let mut bytes = Vec::new();
    loop {
        let next = match abort {
            Some(token) => {
                tokio::select! {biased; _=token.cancelled()=>return Err(ModelError::Aborted),next=stream.next()=>next}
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
    if abort.is_some_and(CancelToken::is_cancelled) {
        return Err(ModelError::Aborted);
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

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

    #[tokio::test]
    async fn already_cancelled_json_read_wins_even_when_body_eof_is_ready() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
            .mount(&server)
            .await;
        for _ in 0..32 {
            let mut response = crate::http::credential_client()
                .get(server.uri())
                .send()
                .await
                .unwrap();
            while response.chunk().await.unwrap().is_some() {}
            let abort = CancelToken::new();
            abort.cancel();
            assert!(matches!(
                read("fixture", response, Some(&abort)).await,
                Err(ModelError::Aborted)
            ));
        }
    }
}
