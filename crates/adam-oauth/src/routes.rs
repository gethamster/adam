//! The stable OAuth redirect (`/eve/v1/oauth/callback`).
//!
//! Identity providers require every redirect URI to be pre-registered, which eve's per-attempt
//! hook route cannot satisfy. adam registers this one stable path instead and, on every
//! callback, looks the `state` up in the pending table and redirects the browser on to the
//! per-attempt hook route that resumes the parked turn. The IdP's query string is forwarded
//! verbatim, so the connection's `complete_authorization` sees exactly what the provider sent.
//!
//! The handler is a plain function over a query string: `adam-host` mounts it, and nothing here
//! depends on the HTTP framework.

use crate::error::OAuthError;
use crate::pending::PendingStore;

/// The public path of the stable redirect.
pub const OAUTH_CALLBACK_ROUTE_PATH: &str = "/eve/v1/oauth/callback";

/// Builds the redirect URI to register with an identity provider.
pub fn oauth_callback_redirect_uri(public_url: &str) -> String {
    // A named workspace mount (`https://host/eve/<name>`) takes the compact `/eve/<name>/v1/...`
    // form the workspace gateway routes (`joinEveRoutePath`).
    let Ok(mut url) = url::Url::parse(public_url) else {
        return format!(
            "{}{OAUTH_CALLBACK_ROUTE_PATH}",
            public_url.trim_end_matches('/')
        );
    };
    let joined = adam_protocol::routes::join_eve_route_path(url.path(), OAUTH_CALLBACK_ROUTE_PATH);
    url.set_path(&joined);
    url.to_string()
}

/// What the host should answer with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OAuthCallbackResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl OAuthCallbackResponse {
    /// A `303 See Other` onto the per-attempt hook route.
    pub fn redirect(location: &str) -> Self {
        Self {
            status: 303,
            headers: vec![
                ("location".into(), location.to_string()),
                ("cache-control".into(), "no-store".into()),
            ],
            body: String::new(),
        }
    }

    /// A JSON error, shaped like the rest of the `/eve/v1` surface.
    pub fn error(status: u16, message: &str) -> Self {
        Self {
            status,
            headers: vec![
                ("content-type".into(), "application/json".into()),
                ("cache-control".into(), "no-store".into()),
            ],
            body: serde_json::json!({ "error": message, "ok": false }).to_string(),
        }
    }

    /// The `Location` header, when this is a redirect.
    pub fn location(&self) -> Option<&str> {
        self.headers
            .iter()
            .find(|(name, _)| name == "location")
            .map(|(_, value)| value.as_str())
    }
}

/// Handles `GET /eve/v1/oauth/callback?state=...&code=...`.
///
/// The pending row is left in place: the workflow's `complete_authorization` consumes it when
/// the hook resumes, so a callback that is delivered twice cannot lose the verifier before the
/// exchange runs.
pub async fn handle_oauth_callback(
    query: &str,
    pending: &PendingStore,
    now_ms: u64,
) -> OAuthCallbackResponse {
    let params: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    let Some(state) = params
        .iter()
        .find(|(key, _)| key == "state")
        .map(|(_, value)| value.clone())
        .filter(|state| !state.is_empty())
    else {
        return OAuthCallbackResponse::error(400, "Missing OAuth state.");
    };

    let record = match pending.get(&state).await {
        Ok(Some(record)) => record,
        Ok(None) => {
            return OAuthCallbackResponse::error(404, &OAuthError::UnknownState(state).to_string());
        }
        Err(error) => return OAuthCallbackResponse::error(500, &error.to_string()),
    };
    if record.expires_at <= now_ms {
        let _ = pending.remove(&state).await;
        return OAuthCallbackResponse::error(410, &OAuthError::Expired.to_string());
    }

    OAuthCallbackResponse::redirect(&forward_url(&record.hook_url, query))
}

/// Appends the IdP's query string to the per-attempt hook route.
pub fn forward_url(hook_url: &str, query: &str) -> String {
    if query.is_empty() {
        return hook_url.to_string();
    }
    match hook_url.split_once('?') {
        Some((base, existing)) if !existing.is_empty() => format!("{base}?{existing}&{query}"),
        Some((base, _)) => format!("{base}?{query}"),
        None => format!("{hook_url}?{query}"),
    }
}

#[cfg(test)]
mod tests {
    use crate::db::open_in_memory;
    use crate::pending::PendingAuthorization;

    use super::*;

    const HOOK_URL: &str =
        "https://agent.example/eve/v1/connections/linear/callback/attempt-1/eve%3Ainbox%3Av1%3Atok";

    async fn store_with(state: &str, expires_at: u64) -> PendingStore {
        let store = PendingStore::new(open_in_memory().await.expect("a database"));
        store
            .insert(&PendingAuthorization {
                state: state.into(),
                scope: "linear".into(),
                principal_key: "app".into(),
                hook_url: HOOK_URL.into(),
                attempt_id: Some("attempt-1".into()),
                instance_id: None,
                code_verifier: Some("verifier".into()),
                redirect_uri: "https://agent.example/eve/v1/oauth/callback".into(),
                issuer: Some("https://idp.example".into()),
                authorization_endpoint: "https://idp.example/authorize".into(),
                token_endpoint: "https://idp.example/token".into(),
                client_id: "client-1".into(),
                client_secret: None,
                resource: None,
                scopes: vec![],
                created_at: 0,
                expires_at,
            })
            .await
            .expect("inserted");
        store
    }

    #[test]
    fn builds_the_stable_redirect_uri() {
        assert_eq!(
            oauth_callback_redirect_uri("https://agent.example"),
            "https://agent.example/eve/v1/oauth/callback"
        );
        assert_eq!(
            oauth_callback_redirect_uri("https://agent.example/"),
            "https://agent.example/eve/v1/oauth/callback"
        );
        assert_eq!(
            oauth_callback_redirect_uri("https://agent.example/agents/one"),
            "https://agent.example/agents/one/eve/v1/oauth/callback"
        );
        assert_eq!(
            oauth_callback_redirect_uri("https://agent.example/eve/support"),
            "https://agent.example/eve/support/v1/oauth/callback"
        );
    }

    #[test]
    fn appends_the_query_to_a_hook_route() {
        assert_eq!(
            forward_url("https://a/hook", "code=abc&state=s"),
            "https://a/hook?code=abc&state=s"
        );
        assert_eq!(
            forward_url("https://a/hook?x=1", "code=abc"),
            "https://a/hook?x=1&code=abc"
        );
        assert_eq!(forward_url("https://a/hook", ""), "https://a/hook");
    }

    #[tokio::test]
    async fn redirects_a_matched_state_onto_the_per_attempt_hook_route() {
        let store = store_with("state-1", 10_000).await;
        let response = handle_oauth_callback("code=abc&state=state-1", &store, 1_000).await;
        assert_eq!(response.status, 303);
        assert_eq!(
            response.location(),
            Some(format!("{HOOK_URL}?code=abc&state=state-1").as_str())
        );
        assert_eq!(
            response
                .headers
                .iter()
                .find(|(name, _)| name == "cache-control")
                .map(|(_, value)| value.as_str()),
            Some("no-store")
        );
    }

    #[tokio::test]
    async fn keeps_the_pending_row_for_the_exchange() {
        let store = store_with("state-1", 10_000).await;
        handle_oauth_callback("code=abc&state=state-1", &store, 1_000).await;
        assert!(store.get("state-1").await.expect("read").is_some());
    }

    #[tokio::test]
    async fn forwards_a_provider_error_to_the_hook_route() {
        let store = store_with("state-1", 10_000).await;
        let response =
            handle_oauth_callback("error=access_denied&state=state-1", &store, 1_000).await;
        assert_eq!(response.status, 303);
        assert!(
            response
                .location()
                .expect("a location")
                .contains("error=access_denied"),
            "{response:?}"
        );
    }

    #[tokio::test]
    async fn rejects_a_callback_without_a_state() {
        let store = store_with("state-1", 10_000).await;
        let response = handle_oauth_callback("code=abc", &store, 1_000).await;
        assert_eq!(response.status, 400);
        assert!(
            response.body.contains("Missing OAuth state."),
            "{response:?}"
        );
    }

    #[tokio::test]
    async fn rejects_an_unknown_state() {
        let store = store_with("state-1", 10_000).await;
        let response = handle_oauth_callback("code=abc&state=other", &store, 1_000).await;
        assert_eq!(response.status, 404);
        assert!(response.body.contains("no pending request"), "{response:?}");
    }

    #[tokio::test]
    async fn rejects_and_clears_an_expired_state() {
        let store = store_with("state-1", 500).await;
        let response = handle_oauth_callback("code=abc&state=state-1", &store, 1_000).await;
        assert_eq!(response.status, 410);
        assert!(store.get("state-1").await.expect("read").is_none());
    }
}
