use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use adam_channel::BoxFuture;
use reqwest::{Client, Method};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;

/// Lazily resolves the current app credential, including after rotation.
pub type TokenSource =
    Arc<dyn Fn() -> BoxFuture<'static, Result<String, EngageError>> + Send + Sync>;

/// A transport, protocol, configuration, or durable-delivery error.
#[derive(Debug, thiserror::Error)]
pub enum EngageError {
    #[error("invalid Engage configuration: {0}")]
    Configuration(String),
    #[error("Engage request failed")]
    Transport(#[source] reqwest::Error),
    #[error("Engage returned {status} ({code})")]
    Board { status: u16, code: String },
    #[error("invalid Engage response: {0}")]
    Response(String),
    #[error("Engage delivery storage failed")]
    Storage(#[from] sqlx::Error),
    #[error("Engage connection authorization failed")]
    Authorization(#[from] adam_definitions::connection::ConnectionAuthError),
    #[error("Engage JSON could not be decoded")]
    Json(#[from] serde_json::Error),
}

/// Claim capability; its token is intentionally redacted from debug output.
#[derive(Clone, Serialize, Deserialize)]
pub struct TaskClaim {
    pub epoch: u64,
    pub token: String,
    pub until: String,
}

impl fmt::Debug for TaskClaim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskClaim")
            .field("epoch", &self.epoch)
            .field("token", &"[redacted]")
            .field("until", &self.until)
            .finish()
    }
}

/// Native client kept independent of an unpublished Engage crate version.
#[derive(Clone)]
pub struct BoardClient {
    http: Client,
    base: Url,
    token: TokenSource,
    profile: Option<String>,
}

impl fmt::Debug for BoardClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoardClient")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl BoardClient {
    /// Creates a client. Plain HTTP is accepted only for loopback development.
    ///
    /// # Errors
    /// Rejects invalid URLs, embedded credentials, query strings, fragments, and remote HTTP.
    pub fn new(base: &str, token: TokenSource) -> Result<Self, EngageError> {
        let mut base =
            Url::parse(base).map_err(|_| EngageError::Configuration("invalid board URL".into()))?;
        let local = matches!(
            base.host_str(),
            Some("localhost" | "127.0.0.1" | "[::1]" | "::1")
        );
        if !matches!(base.scheme(), "http" | "https")
            || (base.scheme() == "http" && !local)
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err(EngageError::Configuration(
                "use an HTTPS board URL without credentials, query, or fragment".into(),
            ));
        }
        if !base.path().ends_with('/') {
            base.set_path(&format!("{}/", base.path()));
        }
        let http = Client::builder()
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| EngageError::Transport(error.without_url()))?;
        Ok(Self {
            http,
            base,
            token,
            profile: None,
        })
    }

    /// Selects an agent profile. This changes authorship without widening permissions.
    pub fn with_profile(mut self, profile: &str) -> Result<Self, EngageError> {
        if profile.is_empty()
            || profile.len() > 100
            || !profile
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        {
            return Err(EngageError::Configuration("invalid agent profile".into()));
        }
        self.profile = Some(profile.into());
        Ok(self)
    }

    /// Returns the configured agent profile, if any.
    pub fn profile(&self) -> Option<&str> {
        self.profile.as_deref()
    }

    /// Returns the canonical mounted Board base URL.
    pub fn url(&self) -> &str {
        self.base.as_str()
    }

    pub(crate) async fn request(
        &self,
        method: Method,
        segments: &[&str],
        query: &[(String, String)],
        body: Option<&Value>,
    ) -> Result<Value, EngageError> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| EngageError::Configuration("board URL cannot contain paths".into()))?
            .pop_if_empty()
            .extend(segments.iter().copied());
        let token = (self.token)().await?;
        let mut request = self.http.request(method, url).query(query);
        if !token.is_empty() {
            request = request.bearer_auth(token);
        }
        if let Some(profile) = &self.profile {
            request = request.header("x-board-profile", profile);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request
            .send()
            .await
            .map_err(|error| EngageError::Transport(error.without_url()))?;
        let status = response.status();
        let value: Value = response
            .json()
            .await
            .map_err(|error| EngageError::Transport(error.without_url()))?;
        if !status.is_success() {
            return Err(EngageError::Board {
                status: status.as_u16(),
                code: value["error"]["code"]
                    .as_str()
                    .unwrap_or("request_failed")
                    .into(),
            });
        }
        Ok(value)
    }

    /// Reads a message and its root conversation through normal Board authorization.
    ///
    /// # Errors
    /// Returns transport, malformed-response, or Board access errors.
    pub async fn read_thread(&self, thread: &str) -> Result<Value, EngageError> {
        self.request(Method::GET, &["messages", thread], &[], None)
            .await
    }

    /// Lists matching thread summaries with Board query filters and paging.
    ///
    /// # Errors
    /// Returns transport, malformed-response, or rejected-filter errors.
    pub async fn search(&self, query: &[(String, String)]) -> Result<Value, EngageError> {
        self.request(Method::GET, &["threads"], query, None).await
    }

    /// Posts a new message or reply using the Board request contract.
    ///
    /// # Errors
    /// Returns transport, validation, access, or conditional-write errors.
    pub async fn post(&self, body: &Value) -> Result<Value, EngageError> {
        self.request(Method::POST, &["messages"], &[], Some(body))
            .await
    }

    /// Replies with a stable client operation ID so ambiguous responses can be retried.
    ///
    /// # Errors
    /// Returns transport, access, validation, or conflicting-operation errors.
    pub async fn reply(
        &self,
        thread: &str,
        text: &str,
        operation: &str,
    ) -> Result<Value, EngageError> {
        self.post(&json!({"re":thread,"text":text,"id":operation}))
            .await
    }

    /// Creates a task thread or promotes an existing root, as the Board protocol permits.
    ///
    /// # Errors
    /// Returns transport, access, validation, or dependency errors.
    pub async fn create_task(&self, body: &Value) -> Result<Value, EngageError> {
        self.request(Method::POST, &["tasks"], &[], Some(body))
            .await
    }

    /// Atomically claims a task; the returned capability must stay private.
    ///
    /// # Errors
    /// Returns transport, access, assignment, dependency, or active-claim errors.
    pub async fn claim_task(&self, id: &str, body: &Value) -> Result<Value, EngageError> {
        self.task_action(id, "claim", body).await
    }

    /// Performs an allowlisted task transition using the supplied protocol body.
    ///
    /// # Errors
    /// Returns configuration, transport, access, or task precondition errors.
    pub async fn task_action(
        &self,
        id: &str,
        action: &str,
        body: &Value,
    ) -> Result<Value, EngageError> {
        if ![
            "claim", "renew", "release", "complete", "fail", "block", "unblock", "reopen",
            "assign", "needs", "cancel",
        ]
        .contains(&action)
        {
            return Err(EngageError::Configuration("invalid task action".into()));
        }
        self.request(Method::POST, &["tasks", id, action], &[], Some(body))
            .await
    }

    /// Replaces this credential principal's watcher registration.
    ///
    /// # Errors
    /// Returns transport, registration validation, or access errors.
    pub async fn register_watcher(&self, body: &Value) -> Result<Value, EngageError> {
        self.request(Method::POST, &["watchers"], &[], Some(body))
            .await
    }

    /// Pulls at most 25 leased matches, ordered by the Board within each thread.
    ///
    /// # Errors
    /// Returns transport, malformed-response, or access errors.
    pub async fn matches(&self) -> Result<Value, EngageError> {
        self.request(
            Method::GET,
            &["watchers", "matches"],
            &[("limit".into(), "25".into())],
            None,
        )
        .await
    }

    /// Acknowledges one match with its current lease, or requests a retry.
    ///
    /// # Errors
    /// Returns transport, access, or expired-lease errors.
    pub async fn acknowledge(&self, id: &str, body: &Value) -> Result<Value, EngageError> {
        self.request(
            Method::POST,
            &["watchers", "matches", id, "ack"],
            &[],
            Some(body),
        )
        .await
    }

    /// Reads the verified actor and principal represented by this credential/profile.
    ///
    /// # Errors
    /// Returns transport, malformed-response, or authentication errors.
    pub async fn me(&self) -> Result<Value, EngageError> {
        self.request(Method::GET, &["me"], &[], None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{header, method, path},
    };

    fn token() -> TokenSource {
        Arc::new(|| Box::pin(async { Ok("private-token".into()) }))
    }

    #[test]
    fn rejects_credential_bearing_or_remote_insecure_urls() {
        for url in [
            "http://board.example",
            "https://user:secret@board.example",
            "https://board.example?token=secret",
            "https://board.example/#fragment",
        ] {
            assert!(BoardClient::new(url, token()).is_err(), "URL {url}");
        }
        assert!(BoardClient::new("http://127.0.0.1:4100", token()).is_ok());
    }

    #[tokio::test]
    async fn prefix_and_encoded_ids_cannot_escape_board() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/board/messages/a%2Fb"))
            .and(header("authorization", "Bearer private-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"message":{"id":"a/b"}})))
            .expect(1)
            .mount(&server)
            .await;
        let client = BoardClient::new(&format!("{}/api/board", server.uri()), token()).unwrap();
        assert_eq!(
            client.read_thread("a/b").await.unwrap()["message"]["id"],
            "a/b"
        );
        assert!(!format!("{client:?}").contains("private-token"));
    }

    #[tokio::test]
    async fn error_debug_does_not_expose_server_error_text_or_credentials() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(403).set_body_json(
                    json!({"error":{"code":"forbidden","message":"private-secret"}}),
                ),
            )
            .mount(&server)
            .await;
        let client = BoardClient::new(&server.uri(), token()).unwrap();
        let error = client.me().await.unwrap_err();
        assert!(matches!(error, EngageError::Board { status: 403, .. }));
        assert!(!format!("{error:?}").contains("private-secret"));
    }
}
