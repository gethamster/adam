//! Opt-in same-origin browser session transport. Session cookies remain HttpOnly.
use adam_client::transport::{
    HttpTransport, Method, TransportError, TransportRequest, TransportResponse,
};
use futures::StreamExt;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthState {
    Loading,
    SignedIn { subject: String, csrf_token: String },
    SignedOut,
    Unavailable,
}

#[cfg(any(target_arch = "wasm32", test))]
#[derive(Clone, Copy)]
pub(crate) enum LoginMethod {
    LocalToken,
    GoogleOidc,
    Other,
}
#[cfg(any(target_arch = "wasm32", test))]
impl LoginMethod {
    pub(crate) fn from_marker(value: Option<&str>) -> Self {
        match value {
            Some("local-token") => Self::LocalToken,
            Some("google-oidc") => Self::GoogleOidc,
            _ => Self::Other,
        }
    }
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::LocalToken => "Sign in to this installation",
            Self::GoogleOidc => "Sign in with Google",
            Self::Other => "Sign in",
        }
    }
}

pub type AuthObserver = Arc<dyn Fn(AuthState) + Send + Sync>;
pub type CommandObserver = Arc<dyn Fn(String) + Send + Sync>;

/// Checks the Runs-owned session without exposing provider tokens to the browser.
pub async fn load_session(transport: &dyn HttpTransport) -> AuthState {
    let Ok(mut response) = transport.send(TransportRequest::get("/auth/session")).await else {
        return AuthState::Unavailable;
    };
    if matches!(response.status, 401 | 403) {
        return AuthState::SignedOut;
    }
    if response.status != 200 {
        return AuthState::Unavailable;
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.body.next().await {
        let Ok(chunk) = chunk else {
            return AuthState::Unavailable;
        };
        if bytes.len() + chunk.len() > 16_384 {
            return AuthState::Unavailable;
        }
        bytes.extend_from_slice(&chunk);
    }
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return AuthState::Unavailable;
    };
    match (value["subject"].as_str(), value["csrf_token"].as_str()) {
        (Some(subject), Some(csrf))
            if !subject.is_empty() && !csrf.is_empty() && !csrf.contains(['\r', '\n']) =>
        {
            AuthState::SignedIn {
                subject: subject.into(),
                csrf_token: csrf.into(),
            }
        }
        _ => AuthState::Unavailable,
    }
}

/// Only accepts same-origin Eve routes and logout, rechecking grants before every request.
/// Expired or unavailable sessions prevent the request; no operation is replayed.
pub struct BrowserTransport {
    inner: Arc<dyn HttpTransport>,
    observer: AuthObserver,
    subject: String,
    command_observer: Option<CommandObserver>,
}
impl BrowserTransport {
    pub fn new(inner: Arc<dyn HttpTransport>, observer: AuthObserver, subject: String) -> Self {
        Self {
            inner,
            observer,
            subject,
            command_observer: None,
        }
    }
    pub fn with_command_observer(mut self, observer: Option<CommandObserver>) -> Self {
        self.command_observer = observer;
        self
    }
}

#[async_trait::async_trait]
impl HttpTransport for BrowserTransport {
    async fn send(
        &self,
        mut request: TransportRequest,
    ) -> Result<TransportResponse, TransportError> {
        if !(request.url.starts_with("/eve/v1/")
            || browser_route(&request.url)
            || request.url == "/auth/logout")
            || request.url.contains(['\\', '\r', '\n'])
        {
            return Err(TransportError::Other(
                "Browser requests must use the same-origin Adam routes.".into(),
            ));
        }
        let state = load_session(self.inner.as_ref()).await;
        (self.observer)(state.clone());
        let AuthState::SignedIn {
            csrf_token,
            subject,
        } = state
        else {
            return Err(TransportError::Other(
                "Your session needs to be checked before continuing.".into(),
            ));
        };
        if subject != self.subject {
            return Err(TransportError::Other(
                "The signed-in person changed. Start a new conversation.".into(),
            ));
        }
        request
            .headers
            .retain(|(name, _)| !name.eq_ignore_ascii_case("x-adam-csrf"));
        if request.method == Method::Post {
            request.headers.push(("X-Adam-CSRF".into(), csrf_token));
            if request.url.starts_with("/eve/v1/")
                && request.headers.iter().any(|(name, value)| {
                    name.eq_ignore_ascii_case("x-adam-initial") && value == "1"
                })
            {
                request.url = "/eve/v1/session".into();
            }
            if request.url.starts_with("/eve/v1/")
                && let Some((_, key)) = request
                    .headers
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case("x-adam-operation"))
            {
                if key.is_empty()
                    || !key
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                {
                    return Err(TransportError::Other(
                        "The request identity is invalid.".into(),
                    ));
                }
                let mut body = request
                    .body
                    .as_ref()
                    .and_then(|b| serde_json::from_slice::<serde_json::Value>(b).ok())
                    .ok_or_else(|| {
                        TransportError::Other("The request could not be prepared.".into())
                    })?;
                let field = if request.url == "/eve/v1/session" {
                    "operationId"
                } else {
                    "deliveryId"
                };
                body[field] = serde_json::json!(key);
                request.body = Some(
                    serde_json::to_vec(&body)
                        .map_err(|_| {
                            TransportError::Other("The request could not be prepared.".into())
                        })?
                        .into(),
                );
            }
        }
        let validate_receipt = request.method == Method::Post
            && request.url.starts_with("/eve/v1/")
            && request
                .headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("x-adam-operation"));
        let operation = request
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("x-adam-operation"))
            .map(|(_, key)| key.clone());
        let is_creation = request.url == "/eve/v1/session";
        let expected_session = request
            .url
            .strip_prefix("/eve/v1/session/")
            .map(str::to_owned);
        let mut response = self.inner.send(request).await?;
        if matches!(response.status, 401 | 403) {
            (self.observer)(load_session(self.inner.as_ref()).await);
        }
        if validate_receipt && (200..300).contains(&response.status) {
            let mut bytes = Vec::new();
            while let Some(chunk) = response.body.next().await {
                let chunk = chunk?;
                if bytes.len() + chunk.len() > 16_384 {
                    return Err(TransportError::Other(
                        "The response could not be verified. Retry the original message.".into(),
                    ));
                }
                bytes.extend_from_slice(&chunk);
            }
            let receipt: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| {
                TransportError::Other(
                    "The response could not be verified. Retry the original message.".into(),
                )
            })?;
            if !receipt["sessionId"].as_str().is_some_and(|v| !v.is_empty())
                || operation.as_deref().is_none_or(|key| {
                    if is_creation {
                        receipt["operationId"].as_str() != Some(key)
                    } else {
                        receipt["deliveryId"].as_str() != Some(key)
                            || receipt["sessionId"].as_str() != expected_session.as_deref()
                    }
                })
            {
                return Err(TransportError::Other(
                    "The response could not be verified. Retry the original message.".into(),
                ));
            }
            response.body = Box::pin(futures::stream::once(async move { Ok(bytes.into()) }));
            if let (Some(observer), Some(operation)) = (&self.command_observer, operation) {
                observer(operation);
            }
        }
        Ok(response)
    }
}

fn browser_route(path: &str) -> bool {
    if path == "/browser/v1/projects" {
        return true;
    }
    let Some(rest) = path.strip_prefix("/browser/v1/sessions/") else {
        return false;
    };
    let parts: Vec<_> = rest.split('/').collect();
    let valid_id = parts.first().is_some_and(|id| {
        !id.is_empty()
            && id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    });
    valid_id
        && (parts.len() == 1
            || (parts.len() == 2
                && matches!(parts[1], "feedback" | "accept" | "promote" | "events")))
}

#[cfg(test)]
mod login_copy_tests {
    use super::LoginMethod;

    #[test]
    fn explicit_methods_use_their_fixed_labels() {
        assert_eq!(
            LoginMethod::from_marker(Some("local-token")).label(),
            "Sign in to this installation"
        );
        assert_eq!(
            LoginMethod::from_marker(Some("google-oidc")).label(),
            "Sign in with Google"
        );
    }

    #[test]
    fn legacy_or_unrecognized_hints_never_become_display_copy() {
        for hint in [
            None,
            Some(""),
            Some("unknown-provider"),
            Some("GOOGLE-OIDC"),
            Some(" google-oidc"),
            Some("<script>alert('token')</script>"),
        ] {
            assert_eq!(LoginMethod::from_marker(hint).label(), "Sign in");
        }
    }
}
