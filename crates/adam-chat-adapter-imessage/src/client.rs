//! Outbound Photon iMessage REST API client: post/edit messages and mark a message read.
//!
//! See the crate's module docs: the Photon API is not publicly documented, so this is a
//! best-effort REST client isolated to this one file.

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::BoxError;

/// Resolved Photon project credentials for one outbound call (`iMessageCredentials`).
#[derive(Clone, Debug, PartialEq)]
pub struct IMessageCredentials {
    pub project_id: String,
    pub project_secret: String,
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

/// Thin REST client over the Photon iMessage API.
#[derive(Clone)]
pub struct IMessageApiClient {
    http: reqwest::Client,
    base_url: String,
}

impl IMessageApiClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            http: reqwest::Client::new(),
            base_url: base_url.into(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url.trim_end_matches('/'), path)
    }

    fn auth(
        &self,
        request: reqwest::RequestBuilder,
        credentials: &IMessageCredentials,
    ) -> reqwest::RequestBuilder {
        request
            .header("x-photon-project-id", &credentials.project_id)
            .header("x-photon-project-secret", &credentials.project_secret)
    }

    pub async fn post_message(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
        body: &JsonValue,
    ) -> Result<(String, JsonValue), BoxError> {
        let response = self
            .auth(self.http.post(self.url("/v1/messages")), credentials)
            .json(&PostMessageRequest { thread_id, body })
            .send()
            .await?
            .error_for_status()?;
        let parsed: PostMessageResponse = response.json().await?;
        Ok((parsed.id, parsed.raw.unwrap_or(JsonValue::Null)))
    }

    pub async fn edit_message(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
        message_id: &str,
        body: &JsonValue,
    ) -> Result<(String, JsonValue), BoxError> {
        let response = self
            .auth(
                self.http
                    .patch(self.url(&format!("/v1/messages/{message_id}"))),
                credentials,
            )
            .json(&PostMessageRequest { thread_id, body })
            .send()
            .await?
            .error_for_status()?;
        let parsed: PostMessageResponse = response.json().await?;
        Ok((parsed.id, parsed.raw.unwrap_or(JsonValue::Null)))
    }

    pub async fn mark_read(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
        message_id: &str,
    ) -> Result<(), BoxError> {
        self.auth(
            self.http
                .post(self.url(&format!("/v1/threads/{thread_id}/read"))),
            credentials,
        )
        .json(&serde_json::json!({ "messageId": message_id }))
        .send()
        .await?
        .error_for_status()?;
        Ok(())
    }

    pub async fn fetch_thread(
        &self,
        credentials: &IMessageCredentials,
        thread_id: &str,
    ) -> Result<JsonValue, BoxError> {
        let response = self
            .auth(
                self.http.get(self.url(&format!("/v1/threads/{thread_id}"))),
                credentials,
            )
            .send()
            .await?
            .error_for_status()?;
        Ok(response.json().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn posts_a_message_with_project_headers() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .and(header("x-photon-project-id", "project-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "msg-1",
                "raw": { "ok": true }
            })))
            .mount(&server)
            .await;

        let client = IMessageApiClient::new(server.uri());
        let credentials = IMessageCredentials {
            project_id: "project-1".into(),
            project_secret: "secret".into(),
        };
        let (id, raw) = client
            .post_message(&credentials, "t1", &serde_json::json!({ "markdown": "hi" }))
            .await
            .unwrap();
        assert_eq!(id, "msg-1");
        assert_eq!(raw, serde_json::json!({ "ok": true }));
    }
}
