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

pub type AuthObserver = Arc<dyn Fn(AuthState) + Send + Sync>;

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
}
impl BrowserTransport {
    pub fn new(inner: Arc<dyn HttpTransport>, observer: AuthObserver, subject: String) -> Self {
        Self {
            inner,
            observer,
            subject,
        }
    }
}

#[async_trait::async_trait]
impl HttpTransport for BrowserTransport {
    async fn send(
        &self,
        mut request: TransportRequest,
    ) -> Result<TransportResponse, TransportError> {
        if !(request.url.starts_with("/eve/v1/") || request.url == "/auth/logout")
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
        }
        let response = self.inner.send(request).await?;
        if matches!(response.status, 401 | 403) {
            (self.observer)(load_session(self.inner.as_ref()).await);
        }
        Ok(response)
    }
}
