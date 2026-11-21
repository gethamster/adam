//! Real authenticated HTTP + native SessionRuntime backed by a reopenable SQLite file.
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::routes::RouteDefinition;
use adam_channel::runtime::{Runtime, SharedRuntime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::AuthFn;
use adam_channel_eve::{channel::eve_channel, types::EveChannelInput};
use adam_client::Client;
use adam_client::clock::TokioSleeper;
use adam_client::session::ClientSession;
use adam_client::transport::ReqwestTransport;
use adam_client::types::{
    ClientOptions, HeadersValue, MessageResult, RespondTurnOptions, SendTurnOptions,
};
use adam_definitions::{BoxFuture, CancelToken};
use adam_host::config::{HostConfig, HostMode};
use adam_host::schedule_collections::SchedulePullConfig;
use adam_host::state::AppState;
use adam_protocol::InputResponse;
use adam_runtime::schedules::vercel::VercelScheduleProvider;
use adam_test_runtime::TestRuntime;
use adam_workflow::{RunStatus, SqliteStore};
use futures::StreamExt;
use serde_json::{Value, json};

use super::model::{self, Control, HEADER};
use super::provider::Service;

pub struct Fixture {
    pub control: Arc<Control>,
    pub database: Arc<SqliteStore>,
    pub state: Arc<AppState>,
    pub pull: SchedulePullConfig,
    pub url: String,
    runtime: Option<TestRuntime>,
    server: Option<tokio::task::JoinHandle<()>>,
}
fn routes() -> Vec<ResolvedChannelDefinition> {
    let channel = eve_channel(
        EveChannelInput::new(vec![AuthFn::new(|request| async move {
            match request.header(HEADER) {
                Some("alice") => Ok(Some(model::actor("alice"))),
                Some("bob") => Ok(Some(model::actor("bob"))),
                _ => Err(adam_channel_auth::AuthError::unauthenticated(
                    Default::default(),
                )),
            }
        })])
        .enforce_session_ownership(true),
    );
    channel
        .routes
        .iter()
        .filter_map(|route| match route {
            RouteDefinition::Http(http) => Some(ResolvedChannelDefinition {
                name: "eve".into(),
                method: http.method.into(),
                url_path: http.path.clone(),
                cors: channel.cors.clone(),
                fetch: http.handler.clone(),
                handler: Some(http.handler.clone()),
                websocket: None,
                receive: channel.receive.clone(),
                definition: Some(channel.clone()),
                adapter: Some(channel.adapter.clone()),
                turn_policy: channel.turn_policy,
                logical_path: "channels/eve.rs".into(),
                source_id: "channels/eve".into(),
                export_name: None,
            }),
            RouteDefinition::WebSocket(_) => None,
        })
        .collect()
}
impl Fixture {
    pub fn open(path: &Path, service: &Service, control: Arc<Control>) -> BoxFuture<'static, Self> {
        let path = path.to_path_buf();
        let origin = service.origin.clone();
        let token = service.state.clone();
        Box::pin(async move {
            let database = Arc::new(SqliteStore::open(path).await.unwrap());
            let provider = VercelScheduleProvider::new(
                origin.clone(),
                Arc::new(move || {
                    let token = token.clone();
                    Box::pin(async move { Ok(token.token()) })
                }),
            )
            .unwrap();
            let store = database.clone();
            let app =
                model::app(control.clone(), Arc::new(provider.clone())).with_store(move |_| store);
            let runtime = TestRuntime::start(app).await;
            let mut channels = routes();
            channels.extend(
                runtime
                    .bundle()
                    .await
                    .all_channels()
                    .into_iter()
                    .filter(|channel| channel.logical_path == "channels/outbox.rs"),
            );
            assert!(
                channels
                    .iter()
                    .any(|channel| channel.logical_path == "channels/outbox.rs"),
                "real compiled proactive receiver"
            );
            let shared: SharedRuntime = runtime.runtime.clone();
            let channels = Arc::new(channels);
            let pull = SchedulePullConfig::new(
                provider,
                vec!["iad1".into(), "sfo1".into()],
                "native-schedule-creators".into(),
                Duration::from_secs(60),
            )
            .unwrap()
            .with_queue_base_url(Arc::new(move |region| {
                Ok(format!("{origin}/queue/{region}"))
            }))
            .with_deployment_id(None);
            let config = HostConfig::new(
                adam_runtime::RuntimeCompiledArtifactsSource::bundled(),
                shared.clone(),
                "127.0.0.1:0".parse().unwrap(),
                Arc::new(adam_workflow::clock::SystemClock),
            )
            .with_mode(HostMode::Development)
            .with_engine(runtime.engine.clone())
            .with_schedule_pull(pull.clone());
            let state = Arc::new(AppState {
                manifest: runtime.artifacts.manifest.clone(),
                module_map: runtime.artifacts.module_map.clone(),
                all_channels: channels.clone(),
                preflight: Vec::new(),
                cross_channel_to: create_cross_channel_to_fn(
                    shared.clone(),
                    to_cross_channel_targets(&channels),
                ),
                attach_session: create_attach_session_fn(shared, SessionHandleMetadata::default()),
                wait_until_tracker: tokio_util::task::TaskTracker::new(),
                cron_token: "fixture-only-not-a-secret".into(),
                agent_name: "native-schedule-collections".into(),
                config,
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let app = adam_host::dispatch::mount(state.clone());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            Self {
                control,
                database,
                state,
                pull,
                url,
                runtime: Some(runtime),
                server: Some(server),
            }
        })
    }
    pub fn client(&self, caller: Option<&str>) -> Client {
        let mut options = ClientOptions::new(&self.url);
        options.headers = caller.map(|who| HeadersValue::Static(vec![(HEADER.into(), who.into())]));
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        Client::with_transport(
            options,
            Arc::new(ReqwestTransport::new(http)),
            Arc::new(TokioSleeper),
        )
    }
    pub fn begin<'a>(
        &'a self,
        prefix: &'a str,
        operation: &'a str,
        input: Value,
    ) -> BoxFuture<'a, (ClientSession, MessageResult)> {
        Box::pin(async move {
            let created = bounded(self.client(Some("alice")).sessions.create(
                format!("{prefix} {}", json!({"operation":operation,"input":input})).into(),
                SendTurnOptions::default(),
            ))
            .await
            .unwrap();
            let result = bounded(created.response.result::<Value>()).await.unwrap();
            (created.session, result)
        })
    }
    pub fn approve<'a>(
        &'a self,
        session: &'a ClientSession,
        request: &'a str,
    ) -> BoxFuture<'a, MessageResult> {
        Box::pin(async move {
            let response = bounded(session.respond(
                vec![InputResponse {
                    request_id: request.into(),
                    option_id: Some("approve".into()),
                    text: None,
                }],
                RespondTurnOptions::default(),
            ))
            .await
            .unwrap();
            bounded(response.result::<Value>()).await.unwrap()
        })
    }
    pub fn manage<'a>(&'a self, operation: &'a str, input: Value) -> BoxFuture<'a, MessageResult> {
        Box::pin(async move {
            let (session, result) = self.begin("MANAGE", operation, input).await;
            if result.input_requests.is_empty() {
                return result;
            }
            assert_eq!(
                result.input_requests.len(),
                1,
                "one actual generated tool approval"
            );
            self.approve(&session, &result.input_requests[0].request_id)
                .await
        })
    }
    pub fn poll<'a>(
        &'a self,
        region: &'a str,
    ) -> BoxFuture<'a, Result<bool, adam_definitions::BoxError>> {
        Box::pin(async move {
            adam_host::schedule_collections::poll_once(
                &self.state,
                &self.pull,
                region,
                &CancelToken::new(),
            )
            .await
        })
    }
    pub fn history<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Vec<Value>> {
        Box::pin(async move {
            let stream = self
                .runtime
                .as_ref()
                .unwrap()
                .runtime
                .get_event_snapshot(id, Default::default())
                .await
                .unwrap();
            let events = bounded(stream.take(2049).collect::<Vec<_>>()).await;
            assert!(events.len() < 2049);
            events
                .into_iter()
                .map(|event| serde_json::to_value(event.unwrap()).unwrap())
                .collect()
        })
    }
    pub fn settled<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Vec<Value>> {
        Box::pin(async move {
            // Native stream subscription terminates at the actual waiting/completed boundary.
            let session = self
                .client(Some("alice"))
                .sessions
                .attach(id, None)
                .unwrap();
            let mut stream = session.stream(Default::default()).unwrap();
            bounded(async {
                let mut events = Vec::new();
                while let Some(event) = stream.next().await {
                    let event = serde_json::to_value(event.unwrap()).unwrap();
                    let done = matches!(
                        event["type"].as_str(),
                        Some(
                            "session.waiting"
                                | "session.completed"
                                | "session.failed"
                                | "turn.completed"
                                | "turn.failed"
                        )
                    );
                    events.push(event);
                    if done {
                        break;
                    }
                }
                events
            })
            .await
        })
    }
    pub fn assert_unapproved_failure<'a>(
        &'a self,
        run_id: &'a str,
        occurrence_id: &'a str,
        name: &'a str,
        schedule_id: &'a str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let run = self
                .runtime
                .as_ref()
                .unwrap()
                .engine
                .get_run(run_id)
                .wait_for_terminal(Duration::from_secs(25))
                .await
                .expect("scheduled native terminal");
            assert_eq!(
                run.status,
                RunStatus::Failed,
                "capability refusal cannot leave an active waiter"
            );
            assert!(run.completed_at.is_some());
            let context = &run.input["serializedContext"];
            assert_eq!(context["eve.capabilities"]["requestInput"], false);
            let occurrence = &context["eve.scheduleOccurrence"];
            assert_eq!(occurrence["executionId"], occurrence_id);
            assert_eq!(occurrence["name"], name);
            assert_eq!(occurrence["scheduleId"], schedule_id);
            assert_eq!(occurrence["collection"], "reminders");
            let expected = model::actor("alice");
            for key in [
                adam_context::keys::AUTH_KEY.name(),
                adam_context::keys::INITIATOR_AUTH_KEY.name(),
            ] {
                let principal: Option<adam_protocol::SessionAuthContext> =
                    serde_json::from_value(context[key].clone()).unwrap();
                let principal = principal.as_ref().expect("revalidated creator");
                assert_eq!(
                    (
                        &principal.principal_type,
                        &principal.authenticator,
                        &principal.issuer,
                        &principal.principal_id,
                        &principal.subject
                    ),
                    (
                        &expected.principal_type,
                        &expected.authenticator,
                        &expected.issuer,
                        &expected.principal_id,
                        &expected.subject
                    )
                );
            }
            let session = self
                .client(Some("alice"))
                .sessions
                .attach(run_id, None)
                .unwrap();
            let mut stream = session.stream(Default::default()).unwrap();
            let events = bounded(async {
                let mut events = Vec::new();
                while let Some(event) = stream.next().await {
                    events.push(serde_json::to_value(event.unwrap()).unwrap());
                }
                events
            })
            .await;
            let requests: Vec<_> = events
                .iter()
                .filter(|event| event["type"] == "input.requested")
                .flat_map(|event| event["data"]["requests"].as_array().unwrap())
                .collect();
            assert_eq!(requests.len(), 1);
            let request = requests[0];
            assert_eq!(request["kind"], "tool-approval");
            assert_eq!(
                request["action"]["toolName"],
                "schedule__reminders__disable"
            );
            assert_eq!(request["action"]["input"]["name"], name);
            let call_id = &request["action"]["callId"];
            assert!(
                events.iter().all(|event| {
                    event["type"] != "action.result"
                        || &event["data"]["result"]["callId"] != call_id
                        || event["data"]["result"]["isError"] == true
                }),
                "no approved successful management result"
            );
            assert!(
                events
                    .iter()
                    .filter(|event| event["type"] == "input.resolved")
                    .flat_map(|event| event["data"]["resolutions"].as_array().unwrap())
                    .all(|resolution| resolution["requestId"] != request["requestId"]
                        || resolution["outcome"] != "approved"),
                "no human approval was granted"
            );
        })
    }

    pub fn close(mut self) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            self.state.wait_until_tracker.close();
            self.state.wait_until_tracker.wait().await;
            if let Some(server) = self.server.take() {
                server.abort();
                let _ = server.await;
            }
            if let Some(runtime) = self.runtime.take() {
                runtime.shutdown().await;
            }
            self.database.pool().close().await;
        })
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            server.abort();
        }
    }
}
#[expect(
    clippy::disallowed_methods,
    reason = "external native fixture bounds HTTP and lease operations outside workflow bodies"
)]
pub async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(25), future)
        .await
        .expect("bounded native schedule operation")
}
