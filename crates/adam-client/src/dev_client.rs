//! Port of eve's `services/dev-client.ts`: `LocalDevelopmentRuntimeArtifactRefresher` tracks the
//! local dev server's runtime-artifact revision (the token the authored-source watcher bumps on
//! every recompile) so a caller can refresh its presentation before the next turn.
//!
//! eve's `createDevelopmentRuntimeArtifactRefresher({ serverUrl })` makes its own anonymous
//! `fetch()` calls, independent of any [`crate::client::Client`] instance's auth. This port keeps
//! that independence: it takes an [`crate::transport::HttpTransport`]/[`crate::clock::Sleeper`]
//! pair directly instead of a `Client`, and never attaches credentials — production callers with
//! access to a `Client` typically share its transport (see the `eve_ports` tests below, which
//! share one [`crate::transport::ScriptedTransport`] with a `Client` exactly as eve's tests share
//! one global `fetch` mock).
//!
//! [`crate::dev_routes`] is the underlying dev-route client this refresher's revision memory sits
//! on top of. A separate, runner-specific variant already exists at
//! `adam-tui/src/runtime_artifacts.rs` (returns the observed change instead of invoking a
//! callback, and does not model an input-responses turn); that file is out of scope here — see
//! `HANDOFF.md`. All 7 cases of `services/dev-client.test.ts` are ported below as `eve_ports`
//! tests; none are adapted.

use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;

use crate::client::SessionContext;
use crate::clock::Sleeper;
use crate::dev_routes::{
    is_local_development_server_url, read_development_runtime_artifacts_revision,
    rebuild_development_runtime_artifacts,
};
use crate::transport::{HttpTransport, RedirectPolicy};

/// A revision change one refresh observed (eve's `DevelopmentRuntimeArtifactChange`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DevelopmentRuntimeArtifactChange {
    pub previous_revision: String,
    pub revision: String,
}

/// Notified with the observed change when a refresh's revision differs from the one remembered
/// from the previous refresh (eve's `onRuntimeArtifactsChanged`).
pub type RuntimeArtifactChangeCallback =
    Arc<dyn Fn(DevelopmentRuntimeArtifactChange) -> BoxFuture<'static, ()> + Send + Sync>;

/// Input for [`DevelopmentRuntimeArtifactRefresher::refresh`]. eve's `message`/`inputResponses`
/// are collapsed to presence flags: `shouldRefreshRuntimeArtifactsForTurn` never inspects their
/// content, only whether a message is present and no input responses are.
#[derive(Default)]
pub struct RefreshInput {
    pub has_message: bool,
    pub has_input_responses: bool,
    pub on_runtime_artifacts_changed: Option<RuntimeArtifactChangeCallback>,
}

/// Tracks local dev runtime-artifact revisions so callers can refresh their presentation before
/// delivering the next turn.
pub trait DevelopmentRuntimeArtifactRefresher: Send + Sync {
    /// Clears the remembered runtime-artifact revision.
    fn clear(&self);
    /// Refreshes the artifact revision before a normal turn.
    fn refresh(&self, input: RefreshInput) -> BoxFuture<'_, ()>;
    /// Forces one rebuild after a local setup action wrote authored source.
    fn refresh_after_source_change(
        &self,
        on_runtime_artifacts_changed: Option<RuntimeArtifactChangeCallback>,
    ) -> BoxFuture<'_, ()>;
    /// Checks for a runtime-artifact revision change while the UI is idle.
    fn refresh_idle(
        &self,
        on_runtime_artifacts_changed: Option<RuntimeArtifactChangeCallback>,
    ) -> BoxFuture<'_, ()>;
}

struct LocalDevelopmentRuntimeArtifactRefresher {
    is_local: bool,
    context: SessionContext,
    artifact_revision: Mutex<Option<String>>,
}

impl LocalDevelopmentRuntimeArtifactRefresher {
    async fn refresh_runtime_artifacts(
        &self,
        rebuild: bool,
        force: bool,
        on_runtime_artifacts_changed: Option<RuntimeArtifactChangeCallback>,
    ) {
        if !self.is_local {
            return;
        }

        let rebuilt = if rebuild {
            rebuild_development_runtime_artifacts(&self.context, force).await
        } else {
            None
        };
        let revision = match rebuilt {
            Some(revision) => Some(revision),
            None => read_development_runtime_artifacts_revision(&self.context, None).await,
        };
        let Some(revision) = revision else {
            return;
        };

        let previous_revision = self.artifact_revision.lock().unwrap().clone();
        if let Some(previous_revision) = previous_revision
            && previous_revision != revision
            && let Some(callback) = &on_runtime_artifacts_changed
        {
            callback(DevelopmentRuntimeArtifactChange {
                previous_revision,
                revision: revision.clone(),
            })
            .await;
        }
        *self.artifact_revision.lock().unwrap() = Some(revision);
    }
}

impl DevelopmentRuntimeArtifactRefresher for LocalDevelopmentRuntimeArtifactRefresher {
    fn clear(&self) {
        *self.artifact_revision.lock().unwrap() = None;
    }

    fn refresh(&self, input: RefreshInput) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if !(input.has_message && !input.has_input_responses) {
                return;
            }
            self.refresh_runtime_artifacts(true, false, input.on_runtime_artifacts_changed)
                .await;
        })
    }

    fn refresh_after_source_change(
        &self,
        on_runtime_artifacts_changed: Option<RuntimeArtifactChangeCallback>,
    ) -> BoxFuture<'_, ()> {
        Box::pin(self.refresh_runtime_artifacts(true, true, on_runtime_artifacts_changed))
    }

    fn refresh_idle(
        &self,
        on_runtime_artifacts_changed: Option<RuntimeArtifactChangeCallback>,
    ) -> BoxFuture<'_, ()> {
        Box::pin(self.refresh_runtime_artifacts(false, false, on_runtime_artifacts_changed))
    }
}

/// Creates a revision-aware local dev runtime-artifact refresher. Never attaches credentials —
/// see the module doc comment.
pub fn create_development_runtime_artifact_refresher(
    server_url: impl Into<String>,
    transport: Arc<dyn HttpTransport>,
    sleeper: Arc<dyn Sleeper>,
) -> Arc<dyn DevelopmentRuntimeArtifactRefresher> {
    let server_url = server_url.into();
    let is_local = is_local_development_server_url(&server_url);
    let context = crate::client::build_session_context(
        server_url,
        RedirectPolicy::default(),
        transport,
        sleeper,
        None,
        None,
    );
    Arc::new(LocalDevelopmentRuntimeArtifactRefresher {
        is_local,
        context,
        artifact_revision: Mutex::new(None),
    })
}

/// Ports of eve `services/dev-client.test.ts` ("runtime-artifact refresher session continuity" and
/// "createDevelopmentRuntimeArtifactRefresher").
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::client::Client;
    use crate::clock::TokioSleeper;
    use crate::transport::{Method, ScriptedResponse, ScriptedTransport, TransportRequest};
    use crate::types::{ClientOptions, SendTurnOptions};
    use adam_protocol::routes::{
        EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH, EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH,
    };
    use serde_json::{Value, json};
    use std::sync::Mutex as StdMutex;

    fn pathname(url: &str) -> String {
        url::Url::parse(url)
            .map(|url| url.path().to_string())
            .unwrap_or_default()
    }

    #[derive(Default)]
    struct DevFetchMockConfig {
        revisions: Vec<String>,
        failed_rebuilds: Vec<bool>,
    }

    /// Port of eve's `createDevFetchMock`: one handler serving both the dev-artifact routes and
    /// plain session create/send/stream requests, so a [`Client`] and a refresher built on the
    /// same transport observe one consistent server.
    fn dev_fetch_mock(config: DevFetchMockConfig) -> ScriptedTransport {
        let next_rebuild_index = StdMutex::new(0usize);
        let next_revision_index = StdMutex::new(0usize);
        let next_session_index = StdMutex::new(0usize);
        let next_delivery_index = StdMutex::new(0usize);

        ScriptedTransport::with_handler(move |request: &TransportRequest| {
            let path = pathname(&request.url);
            if path == EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH {
                let mut index = next_rebuild_index.lock().unwrap();
                let failed = config.failed_rebuilds.get(*index).copied().unwrap_or(false);
                *index += 1;
                if failed {
                    return ScriptedResponse::text(500, "");
                }
            }
            if path == EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH
                || path == EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH
            {
                let mut index = next_revision_index.lock().unwrap();
                let revision = config
                    .revisions
                    .get((*index).min(config.revisions.len().saturating_sub(1)))
                    .cloned()
                    .unwrap_or_else(|| "snapshot".to_string());
                *index += 1;
                return ScriptedResponse::json(200, json!({ "revision": revision }));
            }

            if request.method == Method::Post {
                let session_id = if path == "/eve/v1/session" {
                    let mut index = next_session_index.lock().unwrap();
                    *index += 1;
                    format!("session-{index}")
                } else {
                    path.split('/')
                        .nth(4)
                        .filter(|segment| !segment.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| {
                            let mut index = next_session_index.lock().unwrap();
                            *index += 1;
                            format!("session-{index}")
                        })
                };
                let mut delivery_index = next_delivery_index.lock().unwrap();
                *delivery_index += 1;
                return ScriptedResponse::json(
                    200,
                    json!({ "sessionId": session_id, "deliveryId": format!("delivery-{delivery_index}") }),
                );
            }

            let delivery_index = *next_delivery_index.lock().unwrap();
            let line = json!({
                "type": "session.waiting",
                "data": { "continuationToken": "session-id", "wait": "next-user-message" },
                "meta": {
                    "at": "2026-01-01T00:00:00.000Z",
                    "id": format!("event-{delivery_index}"),
                    "deliveryIds": [format!("delivery-{delivery_index}")],
                },
            })
            .to_string();
            ScriptedResponse::ndjson(
                200,
                vec![
                    (
                        adam_protocol::message::EVE_STREAM_VERSION_HEADER.to_string(),
                        adam_protocol::message::EVE_MESSAGE_STREAM_VERSION.to_string(),
                    ),
                    (
                        adam_protocol::message::EVE_STREAM_TAIL_INDEX_HEADER.into(),
                        "0".into(),
                    ),
                ],
                vec![&line],
            )
        })
    }

    fn client_and_refresher(
        config: DevFetchMockConfig,
        host: &str,
    ) -> (
        Client,
        Arc<dyn DevelopmentRuntimeArtifactRefresher>,
        Arc<ScriptedTransport>,
    ) {
        let transport = Arc::new(dev_fetch_mock(config));
        let client = Client::with_transport(
            ClientOptions::new(host),
            transport.clone(),
            Arc::new(TokioSleeper),
        );
        let refresher = create_development_runtime_artifact_refresher(
            host.to_string(),
            transport.clone(),
            Arc::new(TokioSleeper),
        );
        (client, refresher, transport)
    }

    async fn post_urls_excluding_dev_routes(transport: &ScriptedTransport) -> Vec<String> {
        transport
            .requests
            .lock()
            .await
            .iter()
            .filter(|request| {
                request.method == Method::Post
                    && !pathname(&request.url).starts_with("/eve/v1/dev/runtime-artifacts")
            })
            .map(|request| pathname(&request.url))
            .collect()
    }

    #[tokio::test]
    async fn keeps_the_active_local_session_for_normal_prompts_after_the_dev_artifact_revision_changes()
     {
        let (client, refresher, transport) = client_and_refresher(
            DevFetchMockConfig {
                revisions: vec!["snapshot-a".into(), "snapshot-b".into()],
                failed_rebuilds: vec![],
            },
            "http://127.0.0.1:3000",
        );
        let session = client.sessions.attach("session_test", None).unwrap();

        refresher
            .refresh(RefreshInput {
                has_message: true,
                ..Default::default()
            })
            .await;
        session
            .send("first".into(), SendTurnOptions::default())
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();
        let session_id = session.state().session_id;

        refresher
            .refresh(RefreshInput {
                has_message: true,
                ..Default::default()
            })
            .await;
        session
            .send("second".into(), SendTurnOptions::default())
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();

        assert_eq!(session.state().session_id, session_id);
        assert_eq!(
            post_urls_excluding_dev_routes(&transport).await,
            vec![
                "/eve/v1/session/session_test".to_string(),
                "/eve/v1/session/session_test".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn keeps_the_active_session_eligible_when_a_candidate_rebuild_fails() {
        let (client, refresher, transport) = client_and_refresher(
            DevFetchMockConfig {
                revisions: vec!["snapshot-a".into(), "snapshot-a".into()],
                failed_rebuilds: vec![false, true],
            },
            "http://127.0.0.1:3000",
        );
        let session = client.sessions.attach("session_test", None).unwrap();

        refresher
            .refresh(RefreshInput {
                has_message: true,
                ..Default::default()
            })
            .await;
        session
            .send("first".into(), SendTurnOptions::default())
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();
        let session_id = session.state().session_id;

        refresher
            .refresh(RefreshInput {
                has_message: true,
                ..Default::default()
            })
            .await;
        session
            .send("second".into(), SendTurnOptions::default())
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();

        assert_eq!(session.state().session_id, session_id);
        assert_eq!(
            post_urls_excluding_dev_routes(&transport).await,
            vec![
                "/eve/v1/session/session_test".to_string(),
                "/eve/v1/session/session_test".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn keeps_the_active_local_session_for_input_response_resumes_after_the_dev_artifact_revision_changes()
     {
        let (client, refresher, transport) = client_and_refresher(
            DevFetchMockConfig {
                revisions: vec!["snapshot-a".into(), "snapshot-b".into()],
                failed_rebuilds: vec![],
            },
            "http://localhost:3000",
        );
        let session = client.sessions.attach("session_test", None).unwrap();

        refresher
            .refresh(RefreshInput {
                has_message: true,
                ..Default::default()
            })
            .await;
        session
            .send("approve a tool".into(), SendTurnOptions::default())
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();
        let session_id = session.state().session_id;

        refresher
            .refresh(RefreshInput {
                has_input_responses: true,
                ..Default::default()
            })
            .await;
        session
            .respond(
                vec![adam_protocol::input::InputResponse {
                    option_id: Some("approve".to_string()),
                    request_id: "request-1".to_string(),
                    text: None,
                }],
                SendTurnOptions::default(),
            )
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();

        assert_eq!(session.state().session_id, session_id);
        let requests = transport.requests.lock().await;
        let rebuilds = requests
            .iter()
            .filter(|request| {
                pathname(&request.url) == EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH
            })
            .count();
        assert_eq!(rebuilds, 1);
        drop(requests);
        assert_eq!(
            post_urls_excluding_dev_routes(&transport).await,
            vec![
                "/eve/v1/session/session_test".to_string(),
                "/eve/v1/session/session_test".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn forces_a_rebuild_without_replacing_an_active_session_after_a_known_source_change() {
        let (client, refresher, transport) = client_and_refresher(
            DevFetchMockConfig {
                revisions: vec!["snapshot-a".into(), "snapshot-b".into()],
                failed_rebuilds: vec![],
            },
            "http://localhost:3000",
        );
        let session = client.sessions.attach("session_test", None).unwrap();

        refresher.refresh_idle(None).await;
        session
            .send("first".into(), SendTurnOptions::default())
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();
        let session_id = session.state().session_id;

        refresher.refresh_after_source_change(None).await;

        assert_eq!(session.state().session_id, session_id);
        let requests = transport.requests.lock().await;
        assert!(requests.iter().any(|request| {
            let url = url::Url::parse(&request.url).unwrap();
            request.method == Method::Post
                && url.path() == EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH
                && url.query_pairs().any(|(k, v)| k == "force" && v == "1")
        }));
    }

    #[tokio::test]
    async fn keeps_an_active_session_after_a_known_source_change_without_a_baseline_revision() {
        let (client, refresher, _transport) = client_and_refresher(
            DevFetchMockConfig {
                revisions: vec!["snapshot-b".into()],
                failed_rebuilds: vec![],
            },
            "http://localhost:3000",
        );
        let session = client.sessions.attach("session_test", None).unwrap();

        session
            .send("first".into(), SendTurnOptions::default())
            .await
            .unwrap()
            .result::<Value>()
            .await
            .unwrap();
        let session_id = session.state().session_id;

        refresher.refresh_after_source_change(None).await;

        assert_eq!(session.state().session_id, session_id);
    }

    #[tokio::test]
    async fn reports_local_dev_artifact_revision_changes_for_normal_prompts() {
        let transport = Arc::new(dev_fetch_mock(DevFetchMockConfig {
            revisions: vec!["snapshot-a".into(), "snapshot-b".into()],
            failed_rebuilds: vec![],
        }));
        let refresher = create_development_runtime_artifact_refresher(
            "http://localhost:3000".to_string(),
            transport.clone(),
            Arc::new(TokioSleeper),
        );
        let changes: Arc<StdMutex<Vec<DevelopmentRuntimeArtifactChange>>> =
            Arc::new(StdMutex::new(Vec::new()));
        let on_change: RuntimeArtifactChangeCallback = {
            let changes = changes.clone();
            Arc::new(move |change| {
                let changes = changes.clone();
                Box::pin(async move {
                    changes.lock().unwrap().push(change);
                })
            })
        };

        refresher
            .refresh(RefreshInput {
                has_message: true,
                on_runtime_artifacts_changed: Some(on_change.clone()),
                ..Default::default()
            })
            .await;
        refresher
            .refresh(RefreshInput {
                has_message: true,
                on_runtime_artifacts_changed: Some(on_change),
                ..Default::default()
            })
            .await;

        assert_eq!(
            *changes.lock().unwrap(),
            vec![DevelopmentRuntimeArtifactChange {
                previous_revision: "snapshot-a".to_string(),
                revision: "snapshot-b".to_string(),
            }]
        );
        let requests = transport.requests.lock().await;
        let rebuilds = requests
            .iter()
            .filter(|request| {
                pathname(&request.url) == EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH
            })
            .count();
        let reads = requests
            .iter()
            .filter(|request| pathname(&request.url) == EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH)
            .count();
        assert_eq!(rebuilds, 2);
        assert_eq!(reads, 0);
    }

    #[tokio::test]
    async fn reports_local_dev_artifact_revision_changes_while_idle() {
        let transport = Arc::new(dev_fetch_mock(DevFetchMockConfig {
            revisions: vec!["snapshot-a".into(), "snapshot-b".into()],
            failed_rebuilds: vec![],
        }));
        let refresher = create_development_runtime_artifact_refresher(
            "http://localhost:3000".to_string(),
            transport.clone(),
            Arc::new(TokioSleeper),
        );
        let changes: Arc<StdMutex<Vec<DevelopmentRuntimeArtifactChange>>> =
            Arc::new(StdMutex::new(Vec::new()));
        let on_change: RuntimeArtifactChangeCallback = {
            let changes = changes.clone();
            Arc::new(move |change| {
                let changes = changes.clone();
                Box::pin(async move {
                    changes.lock().unwrap().push(change);
                })
            })
        };

        refresher.refresh_idle(Some(on_change.clone())).await;
        refresher.refresh_idle(Some(on_change)).await;

        assert_eq!(
            *changes.lock().unwrap(),
            vec![DevelopmentRuntimeArtifactChange {
                previous_revision: "snapshot-a".to_string(),
                revision: "snapshot-b".to_string(),
            }]
        );
        let requests = transport.requests.lock().await;
        let rebuilds = requests
            .iter()
            .filter(|request| {
                pathname(&request.url) == EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH
            })
            .count();
        let reads = requests
            .iter()
            .filter(|request| pathname(&request.url) == EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH)
            .count();
        assert_eq!(rebuilds, 0);
        assert_eq!(reads, 2);
    }
}
