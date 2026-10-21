//! Linq v3 REST contracts from the integrity-verified SDK 0.47.1.
use crate::BoxError;
use serde_json::{Value as JsonValue, json};

#[derive(Clone, PartialEq)]
pub struct LinqCredentials {
    pub api_key: String,
    pub signing_secret: Option<String>,
}
impl std::fmt::Debug for LinqCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinqCredentials")
            .field("api_key", &"[redacted]")
            .field(
                "signing_secret",
                &self.signing_secret.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}
/// Validated address retaining historical `:dm`/`:group` IDs without changing durable wire IDs.
pub(crate) fn chat_id(thread: &str) -> Result<&str, BoxError> {
    let value = thread
        .strip_prefix("linq:")
        .ok_or("Invalid Linq thread ID.")?;
    if value.starts_with("pending:") {
        return Err("Send a message before using this pending Linq chat.".into());
    }
    let value = value
        .strip_suffix(":dm")
        .or_else(|| value.strip_suffix(":group"))
        .unwrap_or(value);
    valid_id(value)?;
    if value.contains(':') {
        return Err("Invalid Linq thread ID.".into());
    }
    Ok(value)
}
fn valid_id(value: &str) -> Result<(), BoxError> {
    if value.is_empty()
        || value.len() > 512
        || value.chars().any(char::is_control)
        || value == "."
        || value == ".."
        || value.contains(['/', '\\'])
    {
        return Err("Invalid Linq identifier.".into());
    }
    Ok(())
}
#[derive(Clone)]
pub struct LinqApiClient {
    http: reqwest::Client,
    base_url: String,
}
impl LinqApiClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .expect("valid static Linq client"),
            base_url: base_url.into(),
        }
    }
    pub fn with_http_client(base_url: impl Into<String>, http: reqwest::Client) -> Self {
        Self {
            http,
            base_url: base_url.into(),
        }
    }
    fn url(&self, segments: &[&str]) -> Result<url::Url, BoxError> {
        let mut url = url::Url::parse(&self.base_url)?;
        let loopback = matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
            || matches!(url.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback());
        if url.host().is_none()
            || !(url.scheme() == "https" || url.scheme() == "http" && loopback)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("Invalid Linq API base URL.".into());
        }
        url.path_segments_mut()
            .map_err(|_| "Invalid Linq API base URL.")?
            .pop_if_empty()
            .extend(segments);
        Ok(url)
    }
    fn request(
        &self,
        credentials: &LinqCredentials,
        method: reqwest::Method,
        segments: &[&str],
    ) -> Result<reqwest::RequestBuilder, BoxError> {
        Ok(self
            .http
            .request(method, self.url(segments)?)
            .bearer_auth(&credentials.api_key))
    }
    pub async fn post_message(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        body: &JsonValue,
    ) -> Result<(String, JsonValue), BoxError> {
        let message = crate::format::parts(body)?;
        let pending = thread_id.strip_prefix("linq:pending:");
        let request = if let Some(handle) = pending {
            valid_id(handle)?;
            self.request(credentials, reqwest::Method::POST, &["v3", "messages"])?
                .json(&json!({"to":[handle],"message":message}))
        } else {
            self.request(
                credentials,
                reqwest::Method::POST,
                &["v3", "chats", chat_id(thread_id)?, "messages"],
            )?
            .json(&json!({"message":message}))
        };
        let raw: JsonValue = request.send().await?.error_for_status()?.json().await?;
        let id = raw["message"]["id"]
            .as_str()
            .ok_or("Invalid Linq send response.")?;
        valid_id(id)?;
        let returned_chat = raw["chat_id"]
            .as_str()
            .ok_or("Linq send response is missing chat identity.")?;
        valid_id(returned_chat)?;
        if returned_chat.contains(':') || pending.is_none() && returned_chat != chat_id(thread_id)?
        {
            return Err("Linq send response changed chat scope.".into());
        }
        Ok((id.into(), raw))
    }
    pub async fn fetch_message(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        message_id: &str,
    ) -> Result<Option<JsonValue>, BoxError> {
        let chat = chat_id(thread_id)?;
        valid_id(message_id)?;
        let response = self
            .request(
                credentials,
                reqwest::Method::GET,
                &["v3", "messages", message_id],
            )?
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let raw: JsonValue = response.error_for_status()?.json().await?;
        if raw["id"] != message_id || raw["chat_id"] != chat {
            return Err("Linq message is outside the requested conversation.".into());
        }
        Ok(Some(raw))
    }
    pub async fn edit_message(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        message_id: &str,
        body: &JsonValue,
    ) -> Result<(String, JsonValue), BoxError> {
        self.fetch_message(credentials, thread_id, message_id)
            .await?
            .ok_or("Linq message was not found.")?;
        let message = crate::format::parts(body)?;
        let raw: JsonValue = self
            .request(
                credentials,
                reqwest::Method::PATCH,
                &["v3", "messages", message_id],
            )?
            .json(&json!({"text":message["parts"][0]["value"],"part_index":0}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if raw["id"] != message_id
            || raw["chat_id"]
                .as_str()
                .is_some_and(|id| Some(id) != chat_id(thread_id).ok())
        {
            return Err("Linq edit response changed message scope.".into());
        }
        Ok((message_id.into(), raw))
    }
    pub async fn mark_read(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        _message_id: &str,
    ) -> Result<(), BoxError> {
        self.request(
            credentials,
            reqwest::Method::POST,
            &["v3", "chats", chat_id(thread_id)?, "read"],
        )?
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
        let chat = chat_id(thread_id)?;
        let raw: JsonValue = self
            .request(credentials, reqwest::Method::GET, &["v3", "chats", chat])?
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if raw["id"] != chat {
            return Err("Linq chat lookup changed scope.".into());
        }
        Ok(raw)
    }
    pub async fn fetch_messages(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        options: &adam_chat_adapter::FetchMessagesOptions,
    ) -> Result<JsonValue, BoxError> {
        let mut request = self.request(
            credentials,
            reqwest::Method::GET,
            &["v3", "chats", chat_id(thread_id)?, "messages"],
        )?;
        if let Some(cursor) = &options.cursor {
            request = request.query(&[("cursor", cursor)]);
        }
        if let Some(limit) = options.limit {
            request = request.query(&[("limit", limit.clamp(1, 100).to_string())]);
        }
        let raw: JsonValue = request.send().await?.error_for_status()?.json().await?;
        for message in raw["messages"]
            .as_array()
            .ok_or("Invalid Linq history response.")?
        {
            if message["chat_id"] != chat_id(thread_id)? {
                return Err("Linq history included a foreign conversation.".into());
            }
        }
        Ok(raw)
    }
    pub async fn start_typing(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
    ) -> Result<(), BoxError> {
        let response = self
            .request(
                credentials,
                reqwest::Method::POST,
                &["v3", "chats", chat_id(thread_id)?, "typing"],
            )?
            .send()
            .await?;
        if response.status() != reqwest::StatusCode::FORBIDDEN {
            response.error_for_status()?;
        }
        Ok(())
    }
    pub async fn reaction(
        &self,
        credentials: &LinqCredentials,
        thread_id: &str,
        message_id: &str,
        reaction: &str,
        operation: &str,
    ) -> Result<(), BoxError> {
        self.fetch_message(credentials, thread_id, message_id)
            .await?
            .ok_or("Linq message was not found.")?;
        let kind = match reaction {
            "❤️" | "❤" | "love" => "love",
            "👍" | "like" => "like",
            "👎" | "dislike" => "dislike",
            "😂" | "laugh" => "laugh",
            "‼️" | "‼" | "emphasize" => "emphasize",
            "❓" | "question" => "question",
            _ => return Err("Unsupported Linq reaction.".into()),
        };
        self.request(
            credentials,
            reqwest::Method::POST,
            &["v3", "messages", message_id, "reactions"],
        )?
        .json(&json!({"operation":operation,"type":kind}))
        .send()
        .await?
        .error_for_status()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{bearer_token, body_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    fn credentials() -> LinqCredentials {
        LinqCredentials {
            api_key: "secret-key".into(),
            signing_secret: Some("webhook-secret".into()),
        }
    }
    #[tokio::test]
    async fn posts_v3_parts_under_configured_base_prefix() {
        let server = MockServer::start().await;
        let response = serde_json::json!({"chat_id":"chat-one","message":{"id":"message-one","parts":[{"type":"text","value":"hi"}]}});
        Mock::given(method("POST"))
            .and(path("/api/partner/v3/chats/chat-one/messages"))
            .and(bearer_token("secret-key"))
            .and(body_json(
                serde_json::json!({"message":{"parts":[{"type":"text","value":"hi"}]}}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(response.clone()))
            .expect(1)
            .mount(&server)
            .await;
        let client = LinqApiClient::new(format!("{}/api/partner", server.uri()));
        let (id, raw) = client
            .post_message(
                &credentials(),
                "linq:chat-one",
                &serde_json::json!({"markdown":"hi"}),
            )
            .await
            .unwrap();
        assert_eq!(id, "message-one");
        assert_eq!(raw, response);
    }
    #[tokio::test]
    async fn marks_the_chat_read_without_a_message_body() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v3/chats/chat-one/read"))
            .and(bearer_token("secret-key"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        LinqApiClient::new(server.uri())
            .mark_read(&credentials(), "linq:chat-one:dm", "message-one")
            .await
            .unwrap();
        assert!(server.received_requests().await.unwrap()[0].body.is_empty());
    }
    #[test]
    fn insecure_remote_api_urls_are_rejected_before_authentication() {
        for endpoint in [
            "http://example.com",
            "http://localhost",
            "https://user:password@example.com",
            "https://example.com?token=query",
            "https://example.com#fragment",
        ] {
            assert!(
                LinqApiClient::new(endpoint)
                    .url(&["v3", "chats", "one"])
                    .is_err(),
                "{endpoint}"
            );
        }
        assert!(
            LinqApiClient::new("http://127.0.0.1:1234")
                .url(&["v3", "chats", "one"])
                .is_ok()
        );
        assert!(
            LinqApiClient::new("http://[::1]:1234")
                .url(&["v3", "chats", "one"])
                .is_ok()
        );
    }
}
