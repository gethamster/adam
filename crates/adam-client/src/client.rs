//! HTTP client for talking to a deployed eve agent (`client/client.ts`).

use std::sync::Arc;

use adam_protocol::routes::{EVE_HEALTH_ROUTE_PATH, EVE_INFO_ROUTE_PATH};
use bytes::Bytes;
use futures::future::BoxFuture;

use crate::agent_info::{AgentInfoResponseError, AgentInfoResult, parse_agent_info_result};
use crate::cancel::CancelSignal;
use crate::client_error::ClientError;
#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
use crate::clock::GlooSleeper;
use crate::clock::Sleeper;
#[cfg(not(target_arch = "wasm32"))]
use crate::clock::TokioSleeper;
use crate::health::{HealthResponseError, HealthResult, parse_health_result};
use crate::sessions::ClientSessions;
#[cfg(all(target_arch = "wasm32", feature = "wasm"))]
use crate::transport::GlooTransport;
#[cfg(not(target_arch = "wasm32"))]
use crate::transport::ReqwestTransport;
use crate::transport::{
    HttpTransport, Method, RedirectPolicy, TransportRequest, TransportResponse,
};
use crate::types::{ClientAuth, ClientOptions, HeadersValue, VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER};

#[derive(Debug, thiserror::Error)]
pub enum HealthError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
    #[error(transparent)]
    Response(#[from] HealthResponseError),
}

#[derive(Debug, thiserror::Error)]
pub enum InfoError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
    #[error(transparent)]
    Response(#[from] AgentInfoResponseError),
}

/// Internal configuration a [`crate::session::ClientSession`] uses without depending on `Client`.
#[derive(Clone)]
pub struct SessionContext {
    pub host: String,
    pub redirect: RedirectPolicy,
    pub transport: Arc<dyn HttpTransport>,
    pub sleeper: Arc<dyn Sleeper>,
    resolve_headers_fn: Arc<
        dyn Fn(Option<Vec<(String, String)>>) -> BoxFuture<'static, Vec<(String, String)>>
            + Send
            + Sync,
    >,
}

impl SessionContext {
    pub async fn resolve_headers(
        &self,
        per_request: Option<Vec<(String, String)>>,
    ) -> Vec<(String, String)> {
        (self.resolve_headers_fn)(per_request).await
    }
}

/// HTTP client for talking to a deployed eve agent.
///
/// A single client is bound to one host and auth configuration. Its `sessions` collection can
/// create or attach many independent fixed session handles.
pub struct Client {
    auth: Option<ClientAuth>,
    headers: Option<HeadersValue>,
    host: String,
    redirect: RedirectPolicy,
    transport: Arc<dyn HttpTransport>,
    pub sessions: ClientSessions,
}

impl Client {
    /// Native production constructor: `reqwest` + a real tokio-backed clock. See
    /// `Client::new_wasm` for the wasm32 (`gloo-net`/`gloo-timers`) equivalent, or
    /// [`Client::with_transport`] to plug in any other [`HttpTransport`]/[`Sleeper`] pair.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new(options: ClientOptions) -> Self {
        Self::with_transport(
            options,
            Arc::new(ReqwestTransport::default()),
            Arc::new(TokioSleeper),
        )
    }

    /// wasm32 production constructor: `gloo-net` (browser `fetch()`) + `gloo-timers`/`Date.now()`
    /// — the `use_agent` hook's target (`adam-web`'s only allowed non-`adam-protocol` dependency
    /// is this crate). Requires the `wasm` feature.
    #[cfg(all(target_arch = "wasm32", feature = "wasm"))]
    pub fn new_wasm(options: ClientOptions) -> Self {
        Self::with_transport(options, Arc::new(GlooTransport), Arc::new(GlooSleeper))
    }

    pub fn with_transport(
        options: ClientOptions,
        transport: Arc<dyn HttpTransport>,
        sleeper: Arc<dyn Sleeper>,
    ) -> Self {
        let ClientOptions {
            host,
            auth,
            headers,
            redirect,
        } = options;
        let redirect = redirect.unwrap_or_default();
        let context = build_session_context(
            host.clone(),
            redirect,
            transport.clone(),
            sleeper,
            auth.clone(),
            headers.clone(),
        );
        Self {
            auth,
            headers,
            host,
            redirect,
            transport,
            sessions: ClientSessions::new(context),
        }
    }

    /// Modern collection sharing this client's transport and authenticated header resolver.
    pub fn delivery_sessions(&self) -> crate::delivery_session::DeliverySessions {
        crate::delivery_session::DeliverySessions::new(self.sessions.context())
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    /// Checks the health of the eve agent server.
    pub async fn health(&self) -> Result<HealthResult, HealthError> {
        let url = crate::url::create_client_url(&self.host, EVE_HEALTH_ROUTE_PATH, None);
        let headers = self.resolve_headers(None).await;
        let request = TransportRequest::get(url)
            .headers(headers)
            .redirect(self.redirect);
        let response = self.transport.send(request).await?;
        let status = response.status;
        let response_headers = response.headers.clone();
        let text = response.text().await?;
        if !(200..300).contains(&status) {
            return Err(ClientError::new(status, text, response_headers).into());
        }
        Ok(parse_health_result(&text)?)
    }

    /// Fetches the agent inspection payload from `GET /eve/v1/info`.
    pub async fn info(&self, signal: Option<CancelSignal>) -> Result<AgentInfoResult, InfoError> {
        let response = self
            .fetch_raw(EVE_INFO_ROUTE_PATH, Method::Get, None, None, signal)
            .await?;
        let status = response.status;
        let response_headers = response.headers.clone();
        let text = response.text().await?;
        if !(200..300).contains(&status) {
            return Err(ClientError::new(status, text, response_headers).into());
        }
        Ok(parse_agent_info_result(&text)?)
    }

    /// Performs an authenticated fetch against a path on this eve target.
    pub async fn fetch(
        &self,
        path: &str,
        method: Method,
        body: Option<Bytes>,
        headers: Option<Vec<(String, String)>>,
        signal: Option<CancelSignal>,
    ) -> Result<TransportResponse, crate::transport::TransportError> {
        self.fetch_raw(path, method, body, headers, signal).await
    }

    async fn fetch_raw(
        &self,
        path: &str,
        method: Method,
        body: Option<Bytes>,
        headers: Option<Vec<(String, String)>>,
        signal: Option<CancelSignal>,
    ) -> Result<TransportResponse, crate::transport::TransportError> {
        let url = crate::url::create_client_url(&self.host, path, None);
        let resolved_headers = self.resolve_headers(headers).await;
        let request = TransportRequest {
            method,
            url,
            headers: resolved_headers,
            body,
            redirect: self.redirect,
            signal,
        };
        self.transport.send(request).await
    }

    async fn resolve_headers(
        &self,
        per_request: Option<Vec<(String, String)>>,
    ) -> Vec<(String, String)> {
        resolve_client_headers(&self.headers, &self.auth, per_request).await
    }
}

pub(crate) fn build_session_context(
    host: String,
    redirect: RedirectPolicy,
    transport: Arc<dyn HttpTransport>,
    sleeper: Arc<dyn Sleeper>,
    auth: Option<ClientAuth>,
    headers: Option<HeadersValue>,
) -> SessionContext {
    let resolve_headers_fn: Arc<
        dyn Fn(Option<Vec<(String, String)>>) -> BoxFuture<'static, Vec<(String, String)>>
            + Send
            + Sync,
    > = Arc::new(move |per_request: Option<Vec<(String, String)>>| {
        let headers = headers.clone();
        let auth = auth.clone();
        Box::pin(async move { resolve_client_headers(&headers, &auth, per_request).await })
    });
    SessionContext {
        host,
        redirect,
        transport,
        sleeper,
        resolve_headers_fn,
    }
}

async fn resolve_client_headers(
    headers: &Option<HeadersValue>,
    auth: &Option<ClientAuth>,
    per_request: Option<Vec<(String, String)>>,
) -> Vec<(String, String)> {
    let base = match headers {
        Some(h) => h.resolve().await,
        None => Vec::new(),
    };
    let auth_headers = resolve_auth_headers(auth).await;

    let mut resolved: Vec<(String, String)> = Vec::new();
    let mut set = |name: String, value: String| {
        if let Some(existing) = resolved
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(&name))
        {
            existing.1 = value;
        } else {
            resolved.push((name, value));
        }
    };
    for (k, v) in base {
        set(k, v);
    }
    for (k, v) in auth_headers {
        set(k, v);
    }
    if let Some(per_request) = per_request {
        for (k, v) in per_request {
            set(k, v);
        }
    }
    resolved
}

async fn resolve_auth_headers(auth: &Option<ClientAuth>) -> Vec<(String, String)> {
    let Some(auth) = auth else { return Vec::new() };
    match auth {
        ClientAuth::VercelOidc { token } => {
            let value = token.resolve().await;
            let value = value.trim();
            if value.is_empty() {
                Vec::new()
            } else {
                vec![
                    ("authorization".to_string(), format!("Bearer {value}")),
                    (
                        VERCEL_TRUSTED_OIDC_IDP_TOKEN_HEADER.to_string(),
                        value.to_string(),
                    ),
                ]
            }
        }
        ClientAuth::Bearer(token) => {
            let value = token.resolve().await;
            let value = value.trim();
            if value.is_empty() {
                Vec::new()
            } else {
                vec![("authorization".to_string(), format!("Bearer {value}"))]
            }
        }
        ClientAuth::Basic { username, password } => {
            let password = password.resolve().await;
            vec![(
                "authorization".to_string(),
                format!("Basic {}", encode_basic_credentials(username, &password)),
            )]
        }
    }
}

fn encode_basic_credentials(username: &str, password: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"))
}

/// Ports of eve `client/client.test.ts` ("Client request policy"). All 20 cases are ported below
/// (the three endpoint `it.each` rows folded into one test); none are eve-only. "Keeps an
/// in-flight remote request on one credential snapshot after rollback" drives a real `Client`
/// through `resolve_remote_development_client_options` over `create_development_credential_gate`
/// (both inside this crate), modeled on the same generation-identity race as
/// `dev_credential_gate.rs`'s `keeps_a_restored_grants_failure_when_a_retired_request_completes`.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::agent_info::tests::valid_fixture;
    use crate::clock::TokioSleeper;
    use crate::dev_client_options::{
        RemoteDevelopmentClientOptionsInput, resolve_remote_development_client_options,
    };
    use crate::dev_credential_gate::{
        DevelopmentCredentialGrant, GrantTokenResolution, create_development_credential_gate,
    };
    use crate::dev_request_headers::{DevelopmentHeaderEnv, DevelopmentOidcTokenResolution};
    use crate::transport::{ScriptedResponse, ScriptedTransport};
    use crate::types::{ClientAuth, SendTurnOptions, TokenValue};
    use futures::StreamExt;
    use futures::executor::block_on;
    use serde_json::{Value, json};

    fn client_with(
        options: ClientOptions,
        responses: Vec<ScriptedResponse>,
    ) -> (Client, Arc<ScriptedTransport>) {
        let transport = Arc::new(ScriptedTransport::new(responses));
        (
            Client::with_transport(options, transport.clone(), Arc::new(TokioSleeper)),
            transport,
        )
    }
    fn header<'a>(request: &'a TransportRequest, name: &str) -> Option<&'a str> {
        request
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
    async fn info_of(payload: Value) -> Result<AgentInfoResult, InfoError> {
        let (client, _) = client_with(
            ClientOptions::new("https://eve.test"),
            vec![ScriptedResponse::json(200, payload)],
        );
        client.info(None).await
    }
    fn assert_info_rejected(result: Result<AgentInfoResult, InfoError>) {
        match result {
            Err(InfoError::Response(_)) => {}
            Err(other) => panic!("expected AgentInfoResponseError, got {other:?}"),
            Ok(_) => panic!("expected AgentInfoResponseError, got a valid payload"),
        }
    }
    fn binding(logical_path: &str, owner: &Value) -> Value {
        json!({
            "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": format!("/tmp/test-agent/agent/{logical_path}")},
            "logicalPath": logical_path,
            "owner": owner,
        })
    }
    /// The five requests of eve's "every agent request" cases: info, health, raw fetch, and a
    /// created session's POST + stream.
    fn every_request_responses() -> Vec<ScriptedResponse> {
        vec![
            ScriptedResponse::json(200, valid_fixture()),
            ScriptedResponse::json(
                200,
                json!({"ok": true, "status": "ready", "workflowId": "wf"}),
            ),
            ScriptedResponse::text(204, ""),
            ScriptedResponse::json(202, json!({"sessionId": "session_1", "status": "accepted"})),
            ScriptedResponse::ndjson(
                200,
                vec![("x-eve-stream-version".into(), "25".into())],
                vec![r#"{"type":"session.completed"}"#],
            ),
        ]
    }
    async fn drive_every_request(client: &Client) {
        client.info(None).await.unwrap();
        client.health().await.unwrap();
        client
            .fetch("/custom", Method::Get, None, None, None)
            .await
            .unwrap();
        let created = client
            .sessions
            .create("hello".into(), SendTurnOptions::default())
            .await
            .unwrap();
        let mut events = created.response.events();
        while let Some(event) = events.next().await {
            event.unwrap();
        }
    }

    #[tokio::test]
    async fn forwards_inspection_cancellation_without_changing_authentication() {
        let mut options = ClientOptions::new("https://eve.test");
        options.auth = Some(ClientAuth::Bearer(TokenValue::static_value("test-token")));
        let (client, transport) =
            client_with(options, vec![ScriptedResponse::json(200, valid_fixture())]);
        let signal = CancelSignal::new();
        client.info(Some(signal)).await.unwrap();
        let requests = transport.requests.lock().await;
        assert!(requests[0].signal.is_some());
        assert_eq!(
            header(&requests[0], "authorization"),
            Some("Bearer test-token")
        );
    }

    #[tokio::test]
    async fn rejects_malformed_health_payloads() {
        let (client, _) = client_with(
            ClientOptions::new("https://eve.test"),
            vec![ScriptedResponse::json(
                200,
                json!({"ok": true, "status": "ready", "workflowId": "wf", "extra": true}),
            )],
        );
        assert!(matches!(
            client.health().await,
            Err(HealthError::Response(_))
        ));
    }

    #[tokio::test]
    async fn includes_host_query_parameters_on_every_agent_request() {
        let (client, transport) = client_with(
            ClientOptions::new("https://eve.test?x-vercel-protection-bypass=secret"),
            every_request_responses(),
        );
        drive_every_request(&client).await;
        let requests = transport.requests.lock().await;
        assert_eq!(requests.len(), 5);
        for request in requests.iter() {
            assert!(
                request.url.contains("x-vercel-protection-bypass=secret"),
                "{}",
                request.url
            );
        }
    }

    #[tokio::test]
    async fn enforces_its_redirect_policy_for_info_health_raw_fetch_and_sessions() {
        for (configured, expected) in [
            (None, RedirectPolicy::Error),
            (Some(RedirectPolicy::Error), RedirectPolicy::Error),
            (Some(RedirectPolicy::Manual), RedirectPolicy::Manual),
            (Some(RedirectPolicy::Follow), RedirectPolicy::Follow),
        ] {
            let mut options = ClientOptions::new("https://eve.test");
            options.redirect = configured;
            let (client, transport) = client_with(options, every_request_responses());
            drive_every_request(&client).await;
            let requests = transport.requests.lock().await;
            assert_eq!(requests.len(), 5);
            for request in requests.iter() {
                assert_eq!(request.redirect, expected, "{}", request.url);
            }
        }
    }

    #[tokio::test]
    async fn expands_vercel_oidc_auth_into_the_bearer_and_trusted_oidc_headers() {
        let mut options = ClientOptions::new("https://eve.test");
        options.auth = Some(ClientAuth::VercelOidc {
            token: TokenValue::Resolver(Arc::new(|| Box::pin(async { "oidc-tok".to_string() }))),
        });
        let (client, transport) =
            client_with(options, vec![ScriptedResponse::json(200, valid_fixture())]);
        client.info(None).await.unwrap();
        let requests = transport.requests.lock().await;
        assert_eq!(
            header(&requests[0], "authorization"),
            Some("Bearer oidc-tok")
        );
        assert_eq!(
            header(&requests[0], "x-vercel-trusted-oidc-idp-token"),
            Some("oidc-tok")
        );
    }

    #[tokio::test]
    async fn lets_turn_authorization_override_the_client_bearer_while_retaining_trusted_oidc() {
        let mut options = ClientOptions::new("https://eve.test");
        options.auth = Some(ClientAuth::VercelOidc {
            token: TokenValue::static_value("oidc-tok"),
        });
        let mut responses = every_request_responses();
        let (client, transport) = client_with(options, responses.split_off(3));
        let created = client
            .sessions
            .create(
                "hello".into(),
                SendTurnOptions {
                    headers: Some(vec![(
                        "authorization".into(),
                        "Bearer application-user".into(),
                    )]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut events = created.response.events();
        while let Some(event) = events.next().await {
            event.unwrap();
        }
        let requests = transport.requests.lock().await;
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            let authorizations: Vec<_> = request
                .headers
                .iter()
                .filter(|(k, _)| k.eq_ignore_ascii_case("authorization"))
                .collect();
            assert_eq!(authorizations.len(), 1, "{}", request.url);
            assert_eq!(authorizations[0].1, "Bearer application-user");
            assert_eq!(
                header(request, "x-vercel-trusted-oidc-idp-token"),
                Some("oidc-tok")
            );
        }
    }

    #[tokio::test]
    async fn includes_response_headers_in_info_request_errors() {
        let mut options = ClientOptions::new("https://eve.test");
        options.redirect = Some(RedirectPolicy::Manual);
        let (client, _) = client_with(
            options,
            vec![ScriptedResponse::text(302, "Redirecting...").header(
                "location",
                "https://vercel.com/sso-api?url=https://eve.test",
            )],
        );
        match client.info(None).await {
            Err(InfoError::Client(error)) => assert_eq!(
                error.header("location"),
                Some("https://vercel.com/sso-api?url=https://eve.test")
            ),
            Err(other) => panic!("expected ClientError, got {other:?}"),
            Ok(_) => panic!("expected ClientError"),
        }
    }

    #[tokio::test]
    async fn accepts_a_tool_whose_undefined_output_schema_was_omitted_during_json_serialization() {
        let owner = json!({"feature": "eve:defaults", "kind": "framework"});
        let mut payload = valid_fixture();
        payload["tools"]["static"] = json!([{
            "binding": binding("tools/web_search.ts", &owner),
            "description": "Search the web",
            "hasAuth": false,
            "hasExecute": false,
            "hasModelOutputProjection": false,
            "hasOutputSchema": false,
            "inputSchema": null,
            "logicalPath": "tools/web_search.ts",
            "name": "web_search",
            "owner": owner,
            "requiresApproval": false,
            "sourceId": "eve:defaults:tools/web_search.ts",
            "sourceKind": "module",
        }]);
        let info = info_of(payload).await.unwrap();
        let tool = &info.tools.r#static[0];
        assert!(!tool.has_output_schema);
        assert_eq!(tool.entry.name, "web_search");
        assert!(tool.output_schema.is_none());
    }

    #[tokio::test]
    async fn accepts_the_legacy_optional_instrumentation_field_in_v4_agent_info() {
        let owner = json!({"kind": "application"});
        let mut payload = valid_fixture();
        payload["instrumentation"] = json!({
            "binding": binding("instrumentation.ts", &owner),
            "logicalPath": "instrumentation.ts",
            "owner": owner,
            "sourceId": "instrumentation.ts",
            "sourceKind": "module",
        });
        let info = info_of(payload).await.unwrap();
        let instrumentation = info.instrumentation.unwrap();
        assert_eq!(instrumentation.logical_path, "instrumentation.ts");
    }

    #[tokio::test]
    async fn rejects_unknown_fields_in_the_agent_info_payload() {
        let mut payload = valid_fixture();
        payload["ignoredByClient"] = json!(true);
        assert_info_rejected(info_of(payload).await);
    }

    #[tokio::test]
    async fn rejects_duplicate_public_identities_in_the_agent_info_payload() {
        let owner = json!({"kind": "application"});
        let tool = json!({
            "binding": binding("tools/weather.ts", &owner),
            "description": "Gets weather.",
            "hasAuth": false,
            "hasExecute": true,
            "hasModelOutputProjection": false,
            "hasOutputSchema": false,
            "inputSchema": {"type": "object"},
            "logicalPath": "tools/weather.ts",
            "name": "weather",
            "owner": owner,
            "requiresApproval": false,
            "sourceId": "tools/weather.ts",
            "sourceKind": "module",
        });
        let mut duplicate = tool.clone();
        duplicate["binding"] = binding("tools/forecast.ts", &owner);
        duplicate["logicalPath"] = json!("tools/forecast.ts");
        duplicate["sourceId"] = json!("tools/forecast.ts");
        let mut payload = valid_fixture();
        payload["tools"]["static"] = json!([tool, duplicate]);
        assert_info_rejected(info_of(payload).await);
    }

    #[tokio::test]
    async fn rejects_normalized_channel_route_collisions_in_the_agent_info_payload() {
        let owner = json!({"kind": "application"});
        let route = json!({
            "binding": binding("channels/users.ts", &owner),
            "logicalPath": "channels/users.ts",
            "method": "GET",
            "name": "users",
            "owner": owner,
            "sourceId": "channels/users.ts",
            "sourceKind": "module",
            "urlPath": "/users/:id",
        });
        let mut collision = route.clone();
        collision["binding"] = binding("channels/profiles.ts", &owner);
        collision["logicalPath"] = json!("channels/profiles.ts");
        collision["name"] = json!("profiles");
        collision["sourceId"] = json!("channels/profiles.ts");
        collision["urlPath"] = json!("/users/[profile]");
        let mut payload = valid_fixture();
        payload["channels"]["routes"] = json!([route, collision]);
        assert_info_rejected(info_of(payload).await);
    }

    #[tokio::test]
    async fn rejects_source_provenance_that_disagrees_with_its_compiled_binding() {
        let mut payload = valid_fixture();
        payload["sandbox"]["binding"]["logicalPath"] = json!("sandbox/other.ts");
        assert_info_rejected(info_of(payload).await);
    }

    #[tokio::test]
    async fn rejects_collection_totals_that_disagree_with_their_entries() {
        let mut payload = valid_fixture();
        payload["subagents"] = json!({"local": [], "total": 1});
        assert_info_rejected(info_of(payload).await);
    }

    #[tokio::test]
    async fn rejects_a_non_eve_response_from_the_agent_info_route() {
        assert_info_rejected(info_of(json!({"kind": "eve-agent-info", "version": 1})).await);
    }

    fn incomplete_payload() -> Value {
        json!({
            "agent": {"model": {"id": "openai/gpt-5.5", "routing": {"kind": "gateway", "target": "openai"}}},
            "diagnostics": {"discoveryErrors": 0, "discoveryWarnings": 0},
            "kind": "eve-agent-info",
            "version": 1,
        })
    }

    #[tokio::test]
    async fn rejects_an_incomplete_agent_info_payload() {
        assert_info_rejected(info_of(incomplete_payload()).await);
    }

    #[tokio::test]
    async fn names_the_offending_fields_when_the_agent_info_payload_is_incomplete() {
        match info_of(incomplete_payload()).await {
            Err(InfoError::Response(error)) => {
                assert!(!error.issues.is_empty());
                assert!(error.to_string().contains(':'), "{error}");
            }
            Err(other) => panic!("expected AgentInfoResponseError, got {other:?}"),
            Ok(_) => panic!("expected AgentInfoResponseError"),
        }
    }

    #[tokio::test]
    async fn rejects_a_non_json_body_from_the_agent_info_route() {
        let (client, _) = client_with(
            ClientOptions::new("https://eve.test"),
            vec![
                ScriptedResponse::text(200, "<!doctype html>").header("content-type", "text/html"),
            ],
        );
        assert_info_rejected(client.info(None).await);
    }

    /// eve's `agentModel` declares `endpoint: modelEndpoint.optional()`: absent is valid (the
    /// shape adam-host sends until it resolves endpoint status) while `null` is not (below).
    #[tokio::test]
    async fn accepts_a_model_without_an_endpoint_from_the_agent_info_route() {
        let mut payload = valid_fixture();
        payload["agent"]["model"]
            .as_object_mut()
            .unwrap()
            .remove("endpoint");
        assert!(payload["agent"]["model"].get("endpoint").is_none());
        let info = info_of(payload).await.expect("absent endpoint is valid");
        assert!(info.agent.model.endpoint.is_none());
    }

    #[tokio::test]
    async fn rejects_an_invalid_model_endpoint_from_the_agent_info_route() {
        for endpoint in [
            Value::Null,
            json!({"kind": "gateway", "connected": true}),
            json!({"kind": "external"}),
        ] {
            let mut payload = valid_fixture();
            payload["agent"]["model"]["endpoint"] = endpoint.clone();
            match info_of(payload).await {
                Err(InfoError::Response(_)) => {}
                other => panic!(
                    "endpoint {endpoint}: expected rejection, got ok={}",
                    other.is_ok()
                ),
            }
        }
    }

    /// The second grant's resolver blocks on a oneshot until the main thread signals it, so the
    /// in-flight `fetch()` below is guaranteed to have resolved auth headers against this grant's
    /// generation (inside `resolve_token`, before `resolver().await`) before `rollback()` rolls
    /// the gate back — the same generation-based race
    /// `dev_credential_gate.rs`'s `keeps_a_restored_grants_failure_when_a_retired_request_completes`
    /// targets, exercised here through the full `Client::fetch` path.
    #[test]
    fn keeps_an_in_flight_remote_request_on_one_credential_snapshot_after_rollback() {
        let env = DevelopmentHeaderEnv {
            automation_bypass_secret: Some("bypass-secret".to_string()),
            vercel_oidc_token: None,
        };
        let gate = create_development_credential_gate("https://eve.test", env);

        let (tx, rx) = futures::channel::oneshot::channel::<GrantTokenResolution>();
        let rx = std::sync::Mutex::new(Some(rx));
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let resolver: crate::dev_credential_gate::GrantTokenResolver = Arc::new(move || {
            let receiver = rx.lock().unwrap().take().expect("resolver invoked once");
            started_tx.send(()).ok();
            Box::pin(async move { receiver.await.expect("sender not dropped before send") })
        });
        let rollback = gate
            .authorize(DevelopmentCredentialGrant {
                target_origin: "https://eve.test".to_string(),
                resolve_token: resolver,
            })
            .unwrap();

        let options =
            resolve_remote_development_client_options(RemoteDevelopmentClientOptionsInput {
                credentials: gate.clone(),
                headers: None,
                server_url: "https://eve.test".to_string(),
            })
            .unwrap();
        let transport = Arc::new(ScriptedTransport::new(vec![ScriptedResponse::text(
            200, "",
        )]));
        let client = Client::with_transport(options, transport.clone(), Arc::new(TokioSleeper));

        let handle = std::thread::spawn(move || {
            block_on(client.fetch("/eve/v1/info", Method::Get, None, None, None))
        });

        started_rx
            .recv()
            .expect("resolver signals once it is blocked on the oneshot");
        rollback();
        tx.send(GrantTokenResolution::Resolution(
            DevelopmentOidcTokenResolution::Resolved {
                token: "candidate-token".to_string(),
            },
        ))
        .expect("receiver not dropped");

        handle
            .join()
            .expect("fetch thread panicked")
            .expect("fetch succeeds");

        let requests = block_on(transport.requests.lock());
        assert_eq!(
            header(&requests[0], "authorization"),
            Some("Bearer candidate-token")
        );
        assert_eq!(
            header(&requests[0], "x-vercel-protection-bypass"),
            Some("bypass-secret")
        );
        assert_eq!(
            header(&requests[0], "x-vercel-trusted-oidc-idp-token"),
            Some("candidate-token")
        );
        assert_eq!(block_on(gate.resolve_token()), "");
    }
}
