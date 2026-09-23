//! Resolves and scopes the live target handle exposed as `t.target` (`evals/target.ts`).

use std::sync::Arc;
use std::time::Duration;

use adam_client::Client;
use adam_client::agent_info::AgentInfoResult;
use adam_client::transport::{Method, TransportResponse};
use adam_protocol::routes::create_eve_dev_dispatch_schedule_path;
use bytes::Bytes;

use crate::session::EvalLiveTurn;
use crate::session_manager::{EvalSessionManager, EvalSessionManagerInput};
use crate::types::{EvalAbort, ScheduleDispatchResult, Target, TargetCapabilities, TargetKind};

const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(250);
const HEALTH_TIMEOUT: Duration = Duration::from_secs(60);

/// Live target handle exposed to eval runs (`EveEvalTargetHandle`).
#[derive(Clone)]
pub struct EvalTargetHandle {
    target: Target,
    client: Arc<Client>,
    sessions: Option<EvalSessionManager>,
}

impl std::fmt::Debug for EvalTargetHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EvalTargetHandle")
            .field("target", &self.target)
            .field("scoped", &self.sessions.is_some())
            .finish_non_exhaustive()
    }
}

/// Waits for target health, reads `/eve/v1/info` and builds the handle.
pub async fn resolve_eval_target_handle(
    client: Arc<Client>,
    kind: TargetKind,
    url: &str,
    expected_agent_name: Option<&str>,
) -> Result<EvalTargetHandle, String> {
    wait_for_target_health(&client, url).await?;
    let info = client.info(None).await.map_err(|error| error.to_string())?;
    assert_agent_info_shape(&info, url)?;

    if let Some(expected) = expected_agent_name
        && !matches_expected_agent_name(expected, &info.agent.name)
    {
        return Err(format!(
            "Expected eval target {expected:?} at {url}, but {:?} is responding there.",
            info.agent.name
        ));
    }

    Ok(create_eval_target_handle(
        client,
        kind,
        url,
        capabilities_from_info(&info),
    ))
}

/// Builds a handle from already-known capabilities.
pub fn create_eval_target_handle(
    client: Arc<Client>,
    kind: TargetKind,
    url: &str,
    capabilities: TargetCapabilities,
) -> EvalTargetHandle {
    EvalTargetHandle {
        target: Target {
            kind,
            url: url.to_string(),
            capabilities,
        },
        client,
        sessions: None,
    }
}

impl EvalTargetHandle {
    /// Binds this handle to one eval's session manager, so `attach_session` and `watch_turn`
    /// register with that eval (`scopeEvalTargetHandle`).
    pub fn scoped(&self, sessions: EvalSessionManager) -> Self {
        Self {
            target: self.target.clone(),
            client: Arc::clone(&self.client),
            sessions: Some(sessions),
        }
    }

    pub fn target(&self) -> &Target {
        &self.target
    }

    pub fn kind(&self) -> TargetKind {
        self.target.kind
    }

    pub fn url(&self) -> &str {
        &self.target.url
    }

    pub fn capabilities(&self) -> TargetCapabilities {
        self.target.capabilities
    }

    pub fn client(&self) -> &Arc<Client> {
        &self.client
    }

    fn sessions(&self) -> EvalSessionManager {
        match &self.sessions {
            Some(sessions) => sessions.clone(),
            // eve creates a throwaway `EvalSessionManager` when the handle is unscoped; those
            // sessions are not recorded against any eval.
            None => EvalSessionManager::new(EvalSessionManagerInput {
                client: Arc::clone(&self.client),
                collector: None,
                on_session_start: None,
                signal: crate::abort::EvalSignal::never(),
            }),
        }
    }

    /// Attach to a pre-existing session and consume one turn boundary.
    pub async fn attach_session(
        &self,
        session_id: &str,
        start_index: Option<i64>,
    ) -> Result<crate::session::EvalSession, EvalAbort> {
        self.sessions()
            .attach_session(session_id, start_index)
            .await
    }

    /// Observe one in-progress turn from a session created outside the eval.
    pub fn watch_turn(
        &self,
        session_id: &str,
        start_index: Option<i64>,
    ) -> Result<EvalLiveTurn, EvalAbort> {
        self.sessions().watch_turn(session_id, start_index)
    }

    /// Dispatch a dev-only authored schedule. Requires a target with dev routes enabled.
    pub async fn dispatch_schedule(
        &self,
        schedule_id: &str,
    ) -> Result<ScheduleDispatchResult, EvalAbort> {
        if !self.target.capabilities.dev_routes {
            return Err(EvalAbort::failed(
                "target.dispatch_schedule() requires a target with dev routes enabled.",
            ));
        }
        let response = self
            .fetch(
                &create_eve_dev_dispatch_schedule_path(schedule_id),
                Method::Post,
                None,
            )
            .await?;
        let status = response.status;
        let body = response.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            let detail = body.trim();
            return Err(EvalAbort::failed(if detail.is_empty() {
                format!("Schedule dispatch failed: {status}")
            } else {
                format!("Schedule dispatch failed: {status}, {detail}")
            }));
        }
        parse_schedule_dispatch_result(&body)
    }

    /// Authenticated fetch against the target base URL.
    pub async fn fetch(
        &self,
        path: &str,
        method: Method,
        body: Option<Bytes>,
    ) -> Result<TransportResponse, EvalAbort> {
        Ok(self.client.fetch(path, method, body, None, None).await?)
    }
}

fn capabilities_from_info(info: &AgentInfoResult) -> TargetCapabilities {
    TargetCapabilities {
        dev_routes: info.capabilities.dev_routes
            || info.mode == adam_client::agent_info::AgentInfoMode::Development,
    }
}

/// eve compares against the expected name and against it with an npm package scope stripped
/// (`@acme/agent` matches a runtime reporting `agent`); adam also accepts the
/// `crate-name`/`crate_name` spelling both forms a cargo package author may write.
fn matches_expected_agent_name(expected: &str, actual: &str) -> bool {
    let unscoped = strip_npm_package_scope(expected);
    actual == expected
        || actual == unscoped
        || actual.replace('-', "_") == expected.replace('-', "_")
        || actual.replace('-', "_") == unscoped.replace('-', "_")
}

/// `stripNpmPackageScope`: `@scope/name` → `name`; any other name is returned unchanged.
fn strip_npm_package_scope(name: &str) -> &str {
    match name.strip_prefix('@').and_then(|rest| rest.split_once('/')) {
        Some((_, unscoped)) if !unscoped.is_empty() => unscoped,
        _ => name,
    }
}

async fn wait_for_target_health(client: &Client, url: &str) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + HEALTH_TIMEOUT;
    let mut last_error: Option<String> = None;
    while tokio::time::Instant::now() < deadline {
        match client.health().await {
            Ok(_) => return Ok(()),
            Err(error) => {
                last_error = Some(error.to_string());
                tokio::time::sleep(HEALTH_POLL_INTERVAL).await;
            }
        }
    }
    Err(match last_error {
        None => format!("Timed out waiting for eval target health at {url}."),
        Some(error) => {
            format!("Timed out waiting for eval target health at {url}. Last error: {error}")
        }
    })
}

/// `AgentInfoResult` only deserializes for `kind: "eve-agent-info"` and `version: 4`, so
/// reaching this function already proves the shape; it stays as eve's named seam.
fn assert_agent_info_shape(_info: &AgentInfoResult, _url: &str) -> Result<(), String> {
    Ok(())
}

fn parse_schedule_dispatch_result(body: &str) -> Result<ScheduleDispatchResult, EvalAbort> {
    serde_json::from_str::<ScheduleDispatchResult>(body).map_err(|_| {
        EvalAbort::failed(format!(
            "Schedule dispatch returned an unexpected response shape: {body}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::scripted_client;
    use adam_client::transport::{ScriptedResponse, ScriptedTransport};

    fn handle(transport: Arc<ScriptedTransport>, dev_routes: bool) -> EvalTargetHandle {
        create_eval_target_handle(
            Arc::new(scripted_client(transport)),
            TargetKind::Local,
            "http://eval.test",
            TargetCapabilities { dev_routes },
        )
    }

    #[tokio::test]
    async fn dispatch_schedule_requires_dev_routes() {
        let handle = handle(Arc::new(ScriptedTransport::empty()), false);
        let error = handle.dispatch_schedule("daily").await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "target.dispatch_schedule() requires a target with dev routes enabled."
        );
    }

    #[tokio::test]
    async fn dispatch_schedule_returns_the_dispatched_sessions() {
        let transport = Arc::new(ScriptedTransport::new(vec![ScriptedResponse::json(
            200,
            serde_json::json!({ "scheduleId": "daily", "sessionIds": ["s1", "s2"] }),
        )]));
        let handle = handle(transport, true);
        let result = handle.dispatch_schedule("daily").await.unwrap();
        assert_eq!(result.schedule_id, "daily");
        assert_eq!(result.session_ids, vec!["s1", "s2"]);
    }

    #[tokio::test]
    async fn dispatch_schedule_surfaces_a_non_2xx_body() {
        let transport = Arc::new(ScriptedTransport::new(vec![ScriptedResponse::text(
            500, "boom",
        )]));
        let handle = handle(transport, true);
        assert_eq!(
            handle
                .dispatch_schedule("daily")
                .await
                .unwrap_err()
                .to_string(),
            "Schedule dispatch failed: 500, boom"
        );
    }

    #[tokio::test]
    async fn dispatch_schedule_rejects_an_unexpected_shape() {
        let transport = Arc::new(ScriptedTransport::new(vec![ScriptedResponse::json(
            200,
            serde_json::json!({ "scheduleId": "daily" }),
        )]));
        let handle = handle(transport, true);
        assert!(
            handle
                .dispatch_schedule("daily")
                .await
                .unwrap_err()
                .to_string()
                .starts_with("Schedule dispatch returned an unexpected response shape:")
        );
    }

    #[test]
    fn expected_agent_names_compare_across_spellings() {
        assert!(matches_expected_agent_name("my-agent", "my-agent"));
        assert!(matches_expected_agent_name("my-agent", "my_agent"));
        assert!(!matches_expected_agent_name("my-agent", "other"));
    }

    #[test]
    fn the_handle_exposes_its_target_description() {
        let handle = handle(Arc::new(ScriptedTransport::empty()), true);
        assert_eq!(handle.kind(), TargetKind::Local);
        assert_eq!(handle.url(), "http://eval.test");
        assert!(handle.capabilities().dev_routes);
    }
}
