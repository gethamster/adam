//! The framework-shipped callback route used by in-turn interactive connection authorization
//! (`execution/connections/callback-route.ts`).
//!
//! The connection callback route is the redirect target the workflow body hands to the IdP via
//! `start_authorization`. When the IdP redirects the user's browser back with the OAuth
//! `code`/`state` (or whatever payload the protocol carries), this handler:
//!
//! 1. Parses the inbound request into a JSON-serializable [`AuthorizationCallback`] (params only
//!    — never request headers).
//! 2. Resumes the suspended workflow through the session inbox hook.
//! 3. Renders the standard "Authorization complete" landing page so the user sees a friendly UI
//!    instead of an empty `202 Accepted`.
//!
//! Owning this route in the framework — instead of routing the IdP at the workflow runtime's raw
//! webhook — keeps the public surface namespaced under eve and lets the framework decide
//! delivery policy for connection callbacks.
//!
//! The session tier owns hook resumption, and the connections tier sits below it, so the
//! resume step arrives as an injected [`ResumeAuthorizationCallback`]; `adam-host` mounts the
//! handler with the session's implementation bound.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs, route_handler};
use adam_definitions::connection::AuthorizationCallback;
use adam_definitions::{BoxError, BoxFuture};
use http::{Method, StatusCode};
use serde::{Deserialize, Serialize};

use crate::authorization_complete_page::build_authorization_complete_page;

/// The payload delivered to the suspended session (`AuthorizationCallbackPayload`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingAuthorizationCallback {
    pub attempt_id: String,
    pub connection_name: String,
    pub callback: AuthorizationCallback,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationCallbackEnvelope {
    pub authorization_callback: PendingAuthorizationCallback,
}

/// `{ kind: "authorization-callback", payloads: [...] }`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationCallbackPayload {
    pub kind: AuthorizationCallbackKind,
    pub payloads: Vec<AuthorizationCallbackEnvelope>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuthorizationCallbackKind {
    #[default]
    #[serde(rename = "authorization-callback")]
    AuthorizationCallback,
}

impl AuthorizationCallbackPayload {
    pub fn new(callback: PendingAuthorizationCallback) -> Self {
        Self {
            kind: AuthorizationCallbackKind::AuthorizationCallback,
            payloads: vec![AuthorizationCallbackEnvelope {
                authorization_callback: callback,
            }],
        }
    }
}

/// Resumes the exact authorization attempt through a persisted session/sign-in hook purpose.
/// Implementations must reject other hook purposes before writing, using the exact resolved
/// hook identity rather than looking the token up again (`resumeAuthorizationCallback`).
pub trait ResumeAuthorizationCallback: Send + Sync {
    fn resume(
        &self,
        token: String,
        payload: AuthorizationCallbackPayload,
    ) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// Wraps a closure as a [`ResumeAuthorizationCallback`].
pub struct ResumeAuthorizationCallbackFn<F>(pub F);

impl<F, Fut> ResumeAuthorizationCallback for ResumeAuthorizationCallbackFn<F>
where
    F: Fn(String, AuthorizationCallbackPayload) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<(), BoxError>> + Send + 'static,
{
    fn resume(
        &self,
        token: String,
        payload: AuthorizationCallbackPayload,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin((self.0)(token, payload))
    }
}

/// Handles `GET|POST /eve/v1/connections/:name/callback/:attemptId/:token`.
pub async fn handle_connection_callback_request(
    request: ChannelRequest,
    params: &BTreeMap<String, String>,
    resume: Arc<dyn ResumeAuthorizationCallback>,
) -> ChannelResponse {
    let name = params.get("name").cloned().unwrap_or_default();
    let attempt_id = params.get("attemptId").cloned().unwrap_or_default();
    let token = params.get("token").cloned().unwrap_or_default();

    if name.is_empty() {
        return callback_error(StatusCode::BAD_REQUEST, "Missing connection name.");
    }
    if token.is_empty() {
        return callback_error(StatusCode::BAD_REQUEST, "Missing callback token.");
    }
    if attempt_id.is_empty() {
        return callback_error(StatusCode::BAD_REQUEST, "Missing authorization attempt ID.");
    }

    let callback = project_authorization_callback(&request);
    let payload = AuthorizationCallbackPayload::new(PendingAuthorizationCallback {
        attempt_id,
        connection_name: name,
        callback,
    });

    match resume.resume(token, payload).await {
        Ok(()) => build_authorization_complete_page(),
        Err(_) => callback_error(StatusCode::NOT_FOUND, "Connection callback not pending."),
    }
}

/// Mounts [`handle_connection_callback_request`] as an `adam-channel` route handler.
pub fn connection_callback_route_handler(
    resume: Arc<dyn ResumeAuthorizationCallback>,
) -> RouteHandler {
    route_handler(move |request: ChannelRequest, args: RouteHandlerArgs| {
        let resume = Arc::clone(&resume);
        async move { Ok(handle_connection_callback_request(request, &args.params, resume).await) }
    })
}

fn callback_error(status: StatusCode, message: &str) -> ChannelResponse {
    ChannelResponse::json(
        status,
        &serde_json::json!({ "error": message, "ok": false }),
    )
}

/// Parses the live callback request into the JSON-serializable [`AuthorizationCallback`] handed
/// to `complete_authorization`.
///
/// Only the IdP-returned params (query string, plus a form-encoded body for `form_post` response
/// modes) and the method are captured. Request headers — including any inbound
/// `Cookie`/`Authorization` — are deliberately dropped so they never cross a step boundary.
pub fn project_authorization_callback(request: &ChannelRequest) -> AuthorizationCallback {
    let mut params: BTreeMap<String, String> = request
        .url
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();

    let mut body: Option<String> = None;
    if request.method != Method::GET && request.method != Method::HEAD {
        let text = String::from_utf8(request.body.to_vec()).ok();
        body = text.clone();
        let content_type = request.header("content-type").unwrap_or("").to_string();
        if let Some(text) = text.filter(|text| !text.is_empty())
            && content_type.contains("application/x-www-form-urlencoded")
        {
            for (key, value) in url::form_urlencoded::parse(text.as_bytes()) {
                params.insert(key.into_owned(), value.into_owned());
            }
        }
    }

    AuthorizationCallback {
        params,
        method: request.method.to_string(),
        body,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use adam_protocol::routes::create_eve_connection_callback_route_path;

    use super::*;

    #[derive(Default)]
    struct RecordingResume {
        calls: Mutex<Vec<(String, AuthorizationCallbackPayload)>>,
        fail: bool,
    }

    impl ResumeAuthorizationCallback for RecordingResume {
        fn resume(
            &self,
            token: String,
            payload: AuthorizationCallbackPayload,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.calls.lock().expect("lock").push((token, payload));
            let fail = self.fail;
            Box::pin(async move {
                if fail {
                    Err("hook not found".into())
                } else {
                    Ok(())
                }
            })
        }
    }

    fn route_args(params: &[(&str, &str)]) -> BTreeMap<String, String> {
        params
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    fn request(url: &str) -> ChannelRequest {
        ChannelRequest::new(Method::GET, url::Url::parse(url).expect("a url"))
    }

    #[tokio::test]
    async fn rejects_requests_with_a_missing_connection_name_with_400() {
        let resume = Arc::new(RecordingResume::default());
        let response = handle_connection_callback_request(
            request("https://app.example.com/eve/v1/connections//callback/tok"),
            &route_args(&[("token", "tok")]),
            resume.clone(),
        )
        .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        assert!(resume.calls.lock().expect("lock").is_empty());
    }

    #[tokio::test]
    async fn rejects_requests_with_a_missing_token_with_400() {
        let resume = Arc::new(RecordingResume::default());
        let response = handle_connection_callback_request(
            request("https://app.example.com/eve/v1/connections/linear/callback/"),
            &route_args(&[("name", "linear")]),
            resume.clone(),
        )
        .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        assert!(resume.calls.lock().expect("lock").is_empty());
    }

    #[tokio::test]
    async fn rejects_requests_with_a_missing_attempt_id_with_400() {
        let resume = Arc::new(RecordingResume::default());
        let response = handle_connection_callback_request(
            request("https://app.example.com/eve/v1/connections/linear/callback/tok"),
            &route_args(&[("name", "linear"), ("token", "tok")]),
            resume.clone(),
        )
        .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        assert!(resume.calls.lock().expect("lock").is_empty());
    }

    #[tokio::test]
    async fn forwards_a_get_callback_as_parsed_params_with_no_request_headers() {
        let resume = Arc::new(RecordingResume::default());
        let path =
            create_eve_connection_callback_route_path("linear", "attempt-1", "eve:inbox:v1:tok123");
        let request = request(&format!("https://app.example.com{path}?code=abc&state=xyz"))
            .with_header("x-probe", "1");

        let response = handle_connection_callback_request(
            request,
            &route_args(&[
                ("attemptId", "attempt-1"),
                ("name", "linear"),
                ("token", "eve:inbox:v1:tok123"),
            ]),
            resume.clone(),
        )
        .await;

        assert_eq!(response.status, StatusCode::OK);
        assert_eq!(
            response.header("content-type"),
            Some("text/html; charset=utf-8")
        );
        let body = String::from_utf8(response.body_bytes().to_vec()).expect("utf-8");
        assert!(body.contains("Authorization complete"));
        assert!(body.contains("You can close this tab and return to your app."));
        assert!(body.contains("aria-labelledby=\"authorization-title\""));
        assert!(body.contains("class=\"icon\" aria-hidden=\"true\""));

        let calls = resume.calls.lock().expect("lock");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "eve:inbox:v1:tok123");
        assert_eq!(
            calls[0].1,
            AuthorizationCallbackPayload::new(PendingAuthorizationCallback {
                attempt_id: "attempt-1".into(),
                connection_name: "linear".into(),
                callback: AuthorizationCallback {
                    params: BTreeMap::from([
                        ("code".to_string(), "abc".to_string()),
                        ("state".to_string(), "xyz".to_string()),
                    ]),
                    method: "GET".into(),
                    body: None,
                },
            })
        );
    }

    #[tokio::test]
    async fn captures_form_encoded_post_bodies_before_resuming_the_hook() {
        let resume = Arc::new(RecordingResume::default());
        let path =
            create_eve_connection_callback_route_path("linear", "attempt-1", "eve:inbox:v1:tok123");
        let mut request = ChannelRequest::new(
            Method::POST,
            url::Url::parse(&format!("https://app.example.com{path}")).expect("a url"),
        )
        .with_header("content-type", "application/x-www-form-urlencoded");
        request = request.with_body("code=abc&state=xyz");

        handle_connection_callback_request(
            request,
            &route_args(&[
                ("attemptId", "attempt-1"),
                ("name", "linear"),
                ("token", "eve:inbox:v1:tok123"),
            ]),
            resume.clone(),
        )
        .await;

        let calls = resume.calls.lock().expect("lock");
        let callback = &calls[0].1.payloads[0].authorization_callback.callback;
        assert_eq!(callback.method, "POST");
        assert_eq!(callback.body.as_deref(), Some("code=abc&state=xyz"));
        assert_eq!(
            callback.params,
            BTreeMap::from([
                ("code".to_string(), "abc".to_string()),
                ("state".to_string(), "xyz".to_string()),
            ])
        );
    }

    #[tokio::test]
    async fn returns_404_when_no_hook_is_waiting_on_the_token() {
        let resume = Arc::new(RecordingResume {
            fail: true,
            ..Default::default()
        });
        let path = create_eve_connection_callback_route_path("linear", "attempt-1", "tok");
        let response = handle_connection_callback_request(
            request(&format!("https://app.example.com{path}")),
            &route_args(&[
                ("attemptId", "attempt-1"),
                ("name", "linear"),
                ("token", "eve:inbox:v1:tok"),
            ]),
            resume,
        )
        .await;
        assert_eq!(response.status, StatusCode::NOT_FOUND);
        let body: serde_json::Value = serde_json::from_slice(&response.body_bytes()).expect("json");
        assert_eq!(body.get("ok"), Some(&serde_json::json!(false)));
    }

    #[test]
    fn serializes_the_payload_with_eves_wire_names() {
        let payload = AuthorizationCallbackPayload::new(PendingAuthorizationCallback {
            attempt_id: "attempt-1".into(),
            connection_name: "linear".into(),
            callback: AuthorizationCallback {
                params: BTreeMap::from([("code".to_string(), "abc".to_string())]),
                method: "GET".into(),
                body: None,
            },
        });
        let value = serde_json::to_value(&payload).expect("serializes");
        assert_eq!(
            value.get("kind"),
            Some(&serde_json::json!("authorization-callback"))
        );
        assert_eq!(
            value
                .get("payloads")
                .and_then(|payloads| payloads.get(0))
                .and_then(|entry| entry.get("authorizationCallback"))
                .and_then(|callback| callback.get("connectionName")),
            Some(&serde_json::json!("linear"))
        );
    }
}
