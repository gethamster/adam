//! Client for the dev-only `/eve/v1/dev/*` routes: local host detection, runtime-artifact
//! revision polling/rebuild/suspend/resume, and out-of-band schedule dispatch
//! (`services/dev-client.ts`, `services/dev-client/{runtime-artifacts,local-host}.ts`).
//!
//! All 6 cases of `services/dev-client/runtime-artifacts.test.ts` are ported below as `eve_ports`
//! tests. None are adapted.

use adam_protocol::routes::{
    EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH, EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
    EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH, EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
    create_eve_dev_dispatch_schedule_path,
};
use serde::Deserialize;

use crate::cancel::CancelSignal;
use crate::client::SessionContext;
use crate::transport::{Method, TransportRequest};

const LOCAL_HOSTNAMES: &[&str] = &["localhost", "127.0.0.1", "0.0.0.0", "::1", "[::1]"];

/// Whether `server_url` targets a recognized local development host. Invalid URLs count as remote.
pub fn is_local_development_server_url(server_url: &str) -> bool {
    url::Url::parse(server_url).ok().is_some_and(|url| {
        url.host_str()
            .is_some_and(|host| LOCAL_HOSTNAMES.contains(&host))
    })
}

#[derive(Deserialize)]
struct RevisionBody {
    revision: Option<String>,
}

/// Reads the dev server's runtime-artifacts revision — an opaque token that changes whenever the
/// authored-source watcher recompiles (HMR). Never fails: any transport failure, non-2xx
/// response, or malformed body resolves to `None`.
pub async fn read_development_runtime_artifacts_revision(
    ctx: &SessionContext,
    signal: Option<CancelSignal>,
) -> Option<String> {
    let url = crate::url::create_client_url(&ctx.host, EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH, None);
    let mut request = TransportRequest::get(url);
    if let Some(signal) = signal {
        request = request.signal(signal);
    }
    parse_revision(ctx.transport.send(request).await.ok()?).await
}

/// Forces one rebuild of the dev server's runtime artifacts.
pub async fn rebuild_development_runtime_artifacts(
    ctx: &SessionContext,
    force: bool,
) -> Option<String> {
    let search = if force {
        Some(vec![("force", "1")])
    } else {
        None
    };
    let url = crate::url::create_client_url(
        &ctx.host,
        EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH,
        search.as_deref(),
    );
    let request = TransportRequest::post(url);
    parse_revision(ctx.transport.send(request).await.ok()?).await
}

/// Suspends the dev server's runtime-artifact lease. Returns `true` when the server acknowledged.
pub async fn suspend_development_runtime_artifacts(ctx: &SessionContext, lease_id: &str) -> bool {
    let url = crate::url::create_client_url(
        &ctx.host,
        EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH,
        Some(&[("lease", lease_id)]),
    );
    let request = TransportRequest::post(url);
    ctx.transport
        .send(request)
        .await
        .is_ok_and(|r| (200..300).contains(&r.status))
}

/// Resumes the dev server's runtime-artifact lease.
pub async fn resume_development_runtime_artifacts(
    ctx: &SessionContext,
    lease_id: &str,
    silent: bool,
) -> Option<String> {
    let mut params = vec![("lease", lease_id)];
    if silent {
        params.push(("silent", "1"));
    }
    let url = crate::url::create_client_url(
        &ctx.host,
        EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH,
        Some(&params),
    );
    let request = TransportRequest::post(url);
    parse_revision(ctx.transport.send(request).await.ok()?).await
}

async fn parse_revision(response: crate::transport::TransportResponse) -> Option<String> {
    if !(200..300).contains(&response.status) {
        return None;
    }
    let text = response.text().await.ok()?;
    let body: RevisionBody = serde_json::from_str(&text).ok()?;
    body.revision.filter(|r| !r.is_empty())
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DispatchScheduleResult {
    pub schedule_id: String,
    pub session_ids: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum DevRoutesError {
    #[error(transparent)]
    Client(#[from] crate::client_error::ClientError),
    #[error(transparent)]
    Transport(#[from] crate::transport::TransportError),
    #[error("dev schedule dispatch route returned an invalid response")]
    Invalid,
}

/// Dispatches one compiled authored schedule out-of-band via
/// `POST /eve/v1/dev/schedules/:scheduleId`.
pub async fn dispatch_dev_schedule(
    ctx: &SessionContext,
    schedule_id: &str,
    signal: Option<CancelSignal>,
) -> Result<DispatchScheduleResult, DevRoutesError> {
    let url = crate::url::create_client_url(
        &ctx.host,
        &create_eve_dev_dispatch_schedule_path(schedule_id),
        None,
    );
    let headers = ctx.resolve_headers(None).await;
    let request = TransportRequest {
        method: Method::Post,
        url,
        headers,
        body: None,
        redirect: ctx.redirect,
        signal,
    };
    let response = ctx.transport.send(request).await?;
    let status = response.status;
    let response_headers = response.headers.clone();
    let text = response.text().await?;
    if !(200..300).contains(&status) {
        return Err(crate::client_error::ClientError::new(status, text, response_headers).into());
    }
    serde_json::from_str(&text).map_err(|_| DevRoutesError::Invalid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_local_hostnames_only() {
        assert!(is_local_development_server_url("http://localhost:3000"));
        assert!(is_local_development_server_url("http://127.0.0.1:3000"));
        assert!(!is_local_development_server_url(
            "https://agent.example.com"
        ));
        assert!(!is_local_development_server_url("not a url"));
    }
}

/// Ports of eve `services/dev-client/runtime-artifacts.test.ts`. All 6 cases are ported below;
/// none are adapted.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::client::build_session_context;
    use crate::clock::TokioSleeper;
    use crate::transport::{RedirectPolicy, ScriptedResponse, ScriptedTransport};
    use serde_json::json;
    use std::sync::Arc;

    const SERVER_URL: &str = "http://127.0.0.1:3000";

    fn context_with(responses: Vec<ScriptedResponse>) -> (SessionContext, Arc<ScriptedTransport>) {
        let transport = Arc::new(ScriptedTransport::new(responses));
        let ctx = build_session_context(
            SERVER_URL.to_string(),
            RedirectPolicy::default(),
            transport.clone(),
            Arc::new(TokioSleeper),
            None,
            None,
        );
        (ctx, transport)
    }

    #[tokio::test]
    async fn returns_the_revision_from_a_successful_response() {
        let (ctx, _transport) = context_with(vec![ScriptedResponse::json(
            200,
            json!({"revision": "rev-1"}),
        )]);
        assert_eq!(
            read_development_runtime_artifacts_revision(&ctx, None).await,
            Some("rev-1".to_string())
        );
    }

    #[tokio::test]
    async fn returns_undefined_on_a_non_2xx_response() {
        let (ctx, _transport) = context_with(vec![ScriptedResponse::text(500, "nope")]);
        assert_eq!(
            read_development_runtime_artifacts_revision(&ctx, None).await,
            None
        );
    }

    #[tokio::test]
    async fn returns_undefined_when_the_fetch_rejects() {
        let (ctx, _transport) = context_with(vec![ScriptedResponse {
            status: 200,
            headers: Vec::new(),
            chunks: vec![Err(crate::transport::TransportError::Disconnected(
                "connection refused".to_string(),
            ))],
        }]);
        assert_eq!(
            read_development_runtime_artifacts_revision(&ctx, None).await,
            None
        );
    }

    #[tokio::test]
    async fn returns_undefined_on_a_malformed_or_empty_body() {
        let (ctx, _transport) =
            context_with(vec![ScriptedResponse::json(200, json!({"revision": ""}))]);
        assert_eq!(
            read_development_runtime_artifacts_revision(&ctx, None).await,
            None
        );
    }

    #[tokio::test]
    async fn posts_to_suspend_and_resume_routes() {
        let (ctx, transport) = context_with(vec![
            ScriptedResponse::json(200, json!({"revision": "rev-3"})),
            ScriptedResponse::json(200, json!({"revision": "rev-3"})),
        ]);

        assert!(suspend_development_runtime_artifacts(&ctx, "setup").await);
        assert_eq!(
            resume_development_runtime_artifacts(&ctx, "setup", false).await,
            Some("rev-3".to_string())
        );

        let requests = transport.requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].url,
            format!("{SERVER_URL}{EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH}?lease=setup")
        );
        assert_eq!(requests[0].method, Method::Post);
        assert_eq!(
            requests[1].url,
            format!("{SERVER_URL}{EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH}?lease=setup")
        );
        assert_eq!(requests[1].method, Method::Post);
    }

    #[tokio::test]
    async fn posts_to_the_rebuild_route_and_returns_the_revision() {
        let (ctx, transport) = context_with(vec![ScriptedResponse::json(
            200,
            json!({"revision": "rev-2"}),
        )]);

        assert_eq!(
            rebuild_development_runtime_artifacts(&ctx, false).await,
            Some("rev-2".to_string())
        );

        let requests = transport.requests.lock().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].url,
            format!("{SERVER_URL}{EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH}")
        );
        assert_eq!(requests[0].method, Method::Post);
    }
}
