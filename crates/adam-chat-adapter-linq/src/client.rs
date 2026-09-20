//! Outbound Linq REST API client: post/edit messages and mark a message read.
//!
//! The Linq API is not publicly documented in the eve checkout this port was built from, so the
//! endpoint shapes below are a best-effort, clearly-isolated REST client — see the crate's module
//! docs. Every call goes through [`LinqApiClient`] so a corrected shape only touches this file.

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::BoxError;

/// Resolved Linq credentials for one outbound call (`LinqCredentials`).
#[derive(Clone, Debug, PartialEq)]
pub struct LinqCredentials {
    pub api_key: String,
    pub signing_secret: Option<String>,
}

#[derive(Serialize)]
struct PostMessageRequest<'a> {
    thread_id: &'a str,
    #[serde(flatten)]
    body: &'a JsonValue,
}

#[derive(Deserialize)]
struct PostMessageResponse {
    id: String,
    #[serde(default)]
    raw: Option<JsonValue>,
}

/// Thin REST client over the Linq messaging API.
#[derive(Clone)]
pub struct LinqApiClient {
    http: reqwest::Client,
    base_url: String,
}

impl LinqApiClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            http: reqwest::Client::new(),
            base_url: base_url.into(),
        }
    }

    pub fn with_http_client(base_url: impl Into<String>, http: reqwest::Client) -> Self {
        Self {
            http,
            base_url: base_url.into(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url.trim_end_matches('/'), path)
    }

    pub async fn post_message(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        body: &JsonValue,
    ) -> Result<(String, JsonValue), BoxError> {
        let response = self
            .http
            .post(self.url("/v1/messages"))
            .bearer_auth(&credentials.api_key)
            .json(&PostMessageRequest { thread_id, body })
            .send()
            .await?
            .error_for_status()?;
        let parsed: PostMessageResponse = response.json().await?;
        Ok((parsed.id, parsed.raw.unwrap_or(JsonValue::Null)))
    }

    pub async fn edit_message(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        message_id: &str,
        body: &JsonValue,
    ) -> Result<(String, JsonValue), BoxError> {
        let response = self
            .http
            .patch(self.url(&format!("/v1/messages/{message_id}")))
            .bearer_auth(&credentials.api_key)
            .json(&PostMessageRequest { thread_id, body })
            .send()
            .await?
            .error_for_status()?;
        let parsed: PostMessageResponse = response.json().await?;
        Ok((parsed.id, parsed.raw.unwrap_or(JsonValue::Null)))
    }

    pub async fn mark_read(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        message_id: &str,
    ) -> Result<(), BoxError> {
        self.http
            .post(self.url(&format!("/v1/threads/{thread_id}/read")))
            .bearer_auth(&credentials.api_key)
            .json(&serde_json::json!({ "messageId": message_id }))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    pub async fn fetch_thread(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
    ) -> Result<JsonValue, BoxError> {
        let response = self
            .http
            .get(self.url(&format!("/v1/threads/{thread_id}")))
            .bearer_auth(&credentials.api_key)
            .send()
            .await?
            .error_for_status()?;
        Ok(response.json().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{bearer_token, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn posts_a_message_with_bearer_auth() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .and(bearer_token("key-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "msg-1",
                "raw": { "ok": true }
            })))
            .mount(&server)
            .await;

        let client = LinqApiClient::new(server.uri());
        let credentials = LinqCredentials {
            api_key: "key-1".into(),
            signing_secret: None,
        };
        let (id, raw) = client
            .post_message(&credentials, "t1", &serde_json::json!({ "markdown": "hi" }))
            .await
            .unwrap();
        assert_eq!(id, "msg-1");
        assert_eq!(raw, serde_json::json!({ "ok": true }));
    }

    #[tokio::test]
    async fn marks_a_message_read() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/threads/t1/read"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let client = LinqApiClient::new(server.uri());
        let credentials = LinqCredentials {
            api_key: "key-1".into(),
            signing_secret: None,
        };
        client.mark_read(&credentials, "t1", "m1").await.unwrap();
    }
}
