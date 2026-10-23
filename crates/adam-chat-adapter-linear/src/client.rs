use crate::{LinearAdapter, LinearError};
use serde_json::{Value, json};

impl LinearAdapter {
    pub(crate) async fn graphql(
        &self,
        operation: &str,
        query: &str,
        variables: Value,
    ) -> Result<Value, LinearError> {
        let mut response = self
            .client
            .post(self.endpoint.clone())
            .header("authorization", &self.config.token)
            .json(&json!({"operationName":operation,"query":query,"variables":variables}))
            .send()
            .await
            .map_err(|_| LinearError::Transport)?;
        let status = response.status();
        if status.as_u16() == 429 {
            return Err(LinearError::RateLimited);
        }
        if !status.is_success() && status.as_u16() != 400 {
            return Err(LinearError::Api(status.as_u16()));
        }
        if response
            .content_length()
            .is_some_and(|size| size > 4 * 1024 * 1024)
        {
            return Err(LinearError::Response);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| LinearError::Transport)? {
            if chunk.len() > (4 * 1024 * 1024usize).saturating_sub(body.len()) {
                return Err(LinearError::Response);
            }
            body.extend_from_slice(&chunk);
        }
        let body: Value = serde_json::from_slice(&body).map_err(|_| {
            if status.is_success() {
                LinearError::Response
            } else {
                LinearError::Api(status.as_u16())
            }
        })?;
        if let Some(errors) = body
            .get("errors")
            .and_then(Value::as_array)
            .filter(|errors| !errors.is_empty())
        {
            let is_missing = errors.iter().all(|error| {
                let kind = error
                    .pointer("/extensions/type")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let message = error["message"]
                    .as_str()
                    .unwrap_or_default()
                    .to_ascii_lowercase();
                kind == "invalid input"
                    && (message.contains("entity not found")
                        || message.contains("could not find referenced"))
            });
            if is_missing {
                return Err(LinearError::NotFound);
            }
            if errors.iter().any(|error| {
                error.pointer("/extensions/type").and_then(Value::as_str) == Some("ratelimited")
                    || error.pointer("/extensions/code").and_then(Value::as_str)
                        == Some("RATELIMITED")
            }) {
                return Err(LinearError::RateLimited);
            }
            return Err(LinearError::Graphql);
        }
        if !status.is_success() {
            return Err(LinearError::Api(status.as_u16()));
        }
        body.get("data")
            .filter(|data| data.is_object())
            .cloned()
            .ok_or(LinearError::Response)
    }
}
