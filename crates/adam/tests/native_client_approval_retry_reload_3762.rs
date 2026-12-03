//! Native #3762 client/store → real eve HTTP routes → file-backed SQLite session workflow.
//! The only model and authenticator are explicit local fixtures; no scripted event transport.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::routes::RouteDefinition;
use adam_channel::runtime::{Runtime, SharedRuntime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::AuthFn;
use adam_channel_eve::{channel::eve_channel, types::EveChannelInput};
use adam_client::eve_agent_store::{AgentStore, EveAgentStoreInit, EveAgentStoreStatus};
use adam_client::message_reducer::default_message_reducer;
use adam_client::message_reducer_types::{
    EveDynamicToolPart, EveMessageData, EveMessagePart, ToolPartState,
};
use adam_client::transport::{RedirectPolicy, ReqwestTransport};
use adam_client::types::{
    ClientOptions, ClientSessionState, HeadersValue, RespondTurnOptions, SendTurnOptions,
};
use adam_client::{Client, clock::TokioSleeper};
use adam_definitions::approval::{
    Approval, ApprovalResponseDecision, ApprovalResponseKind, ApprovalStatus,
};
use adam_definitions::tool::{ToolDefinition, ToolOutcome};
use adam_host::{
    config::{HostConfig, HostMode},
    state::AppState,
};
use adam_model::{
    SharedModel,
    mock::{MockModel, MockModelResponse, MockModelToolCall},
};
use adam_protocol::{CancelTurnResult, InputResponse, SessionAuthContext, UserContent};
use adam_test_runtime::{TestApp, TestRuntime};
use adam_workflow::SqliteStore;
use futures::{FutureExt, StreamExt};
use serde_json::{Value, json};

// Some fault journeys stop the native worker while their HTTP/address host stays alive.
// Keep process-global app/model setup exclusive until the entire fixture is closed/dropped.
static FIXTURE_SCOPE: LazyLock<Arc<tokio::sync::Mutex<()>>> =
    LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

const TOOL: &str = "authorized_change";
const CALL: &str = "call-native-3762";
const HEADER: &str = "x-adam-3762-fixture-user";
type Store = Arc<AgentStore<EveMessageData>>;

#[derive(Clone, Debug, PartialEq)]
struct PolicyObservation {
    request: String,
    call: String,
    requester: Option<String>,
    responder: String,
    decision: ApprovalResponseKind,
}
#[derive(Default)]
struct Observations {
    policies: Mutex<Vec<PolicyObservation>>,
    effects: AtomicUsize,
    models: AtomicUsize,
}

fn actor(name: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "local-3762-fixture".into(),
        issuer: None,
        principal_id: name.into(),
        principal_type: "user".into(),
        subject: None,
    }
}

fn tool(observed: Arc<Observations>) -> ToolDefinition {
    let effects = observed.clone();
    let mut tool = ToolDefinition::new("Perform the approved change.",
        json!({"type":"object","properties":{"service":{"type":"string"}},"required":["service"],"additionalProperties":false})
            .as_object().unwrap().clone(),
        Arc::new(move |input, _| {
            let observed = effects.clone();
            Box::pin(async move {
                assert_eq!(input, json!({"service":"api"}));
                observed.effects.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(json!({"changed":"api"})))
            })
        }));
    tool.approval = Some(Approval::Configured {
        request: Arc::new(|_| Box::pin(async { Ok(ApprovalStatus::UserApproval) })),
        response: Some(Arc::new(move |ctx| {
            let observed = observed.clone();
            Box::pin(async move {
                assert_eq!(ctx.request.tool_name, TOOL);
                assert_eq!(ctx.request.tool_input, Some(json!({"service":"api"})));
                assert_eq!(
                    ctx.session
                        .initiator
                        .as_ref()
                        .map(|a| a.principal_id.as_str()),
                    Some("alice")
                );
                observed.policies.lock().unwrap().push(PolicyObservation {
                    request: ctx.request.request_id.clone(),
                    call: ctx.request.call_id.clone(),
                    requester: ctx
                        .request
                        .principal
                        .as_ref()
                        .map(|a| a.principal_id.clone()),
                    responder: ctx.responder.principal_id.clone(),
                    decision: ctx.response.decision,
                });
                Ok(
                    if (ctx.response.decision == ApprovalResponseKind::Approve
                        && ctx.responder.principal_id == "bob")
                        || (ctx.response.decision == ApprovalResponseKind::Cancel
                            && ctx.responder.principal_id == "alice")
                    {
                        ApprovalResponseDecision::Allowed
                    } else {
                        ApprovalResponseDecision::Rejected {
                            reason: "Wrong responder.".into(),
                        }
                    },
                )
            })
        })),
    });
    tool
}

fn routes(enforce_ownership: bool) -> Vec<ResolvedChannelDefinition> {
    let channel = eve_channel(
        EveChannelInput::new(vec![AuthFn::new(|request| async move {
            match request.header(HEADER) {
                Some("alice") => Ok(Some(actor("alice"))),
                Some("bob") => Ok(Some(actor("bob"))),
                _ => Err(adam_channel_auth::AuthError::unauthenticated(
                    Default::default(),
                )),
            }
        })])
        .enforce_session_ownership(enforce_ownership),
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

struct Fixture {
    runtime: Option<TestRuntime>,
    database: Arc<SqliteStore>,
    server: Option<tokio::task::JoinHandle<()>>,
    host: String,
    observed: Arc<Observations>,
    _directory: Option<tempfile::TempDir>,
    // Declared last so runtime/server/directory fields drop before global setup is released.
    _scope: tokio::sync::OwnedMutexGuard<()>,
}
impl Fixture {
    async fn start() -> Self {
        Self::start_with(|app, _| app).await
    }
    async fn start_with(configure: impl FnOnce(TestApp, Arc<Observations>) -> TestApp) -> Self {
        Self::start_with_routes(configure, false, None).await
    }
    /// Explicit ownership mode; ordinary approval fixtures keep their original policy.
    async fn start_owned(directory: tempfile::TempDir) -> Self {
        Self::start_with_routes(
            |app, _| {
                use adam_definitions::agent::{
                    AgentDefinition, Experimental, WorkflowConfig, WorkflowRetention,
                };
                let agent = AgentDefinition {
                    experimental: Some(Experimental {
                        workflow: Some(WorkflowConfig {
                            retention: Some(WorkflowRetention::Default),
                            ..Default::default()
                        }),
                    }),
                    ..AgentDefinition::new(app.model.clone())
                };
                app.with_agent(agent)
            },
            true,
            Some(directory),
        )
        .await
    }
    async fn start_with_routes(
        configure: impl FnOnce(TestApp, Arc<Observations>) -> TestApp,
        enforce_ownership: bool,
        directory: Option<tempfile::TempDir>,
    ) -> Self {
        Self::start_with_routes_and_adapter(configure, enforce_ownership, directory, None).await
    }
    /// Explicit custom adapter mode uses the same authored registry and actual mounted route.
    async fn start_with_routes_and_adapter(
        configure: impl FnOnce(TestApp, Arc<Observations>) -> TestApp,
        enforce_ownership: bool,
        directory: Option<tempfile::TempDir>,
        adapter: Option<adam_channel::adapter::ChannelAdapter>,
    ) -> Self {
        let scope = FIXTURE_SCOPE.clone().lock_owned().await;
        let explicit_directory = directory.is_some();
        let root = std::env::var_os("ADAM_3762_DIAGNOSTIC_OUTPUT");
        let preserve_explicit = explicit_directory && root.is_some();
        let mut directory = directory.unwrap_or_else(|| match root {
            Some(path) => tempfile::tempdir_in(path).unwrap(),
            None => tempfile::tempdir().unwrap(),
        });
        if preserve_explicit {
            directory.disable_cleanup(true);
            eprintln!("native_3762_owned_directory={}", directory.path().display());
        }
        let mut directory = Some(directory);
        let retained = (!explicit_directory)
            .then(|| std::env::var_os("ADAM_3762_DIAGNOSTIC_OUTPUT"))
            .flatten()
            .map(|_| directory.take().unwrap().keep());
        let path = retained
            .as_deref()
            .unwrap_or_else(|| directory.as_ref().unwrap().path());
        if retained.is_some() {
            eprintln!("native_3762_owned_directory={}", path.display());
        }
        let database = Arc::new(
            SqliteStore::open(path.join("session.sqlite"))
                .await
                .unwrap(),
        );
        let observed = Arc::new(Observations::default());
        let models = observed.clone();
        let model = MockModel::respond(move |request| {
            models.models.fetch_add(1, Ordering::SeqCst);
            if request.tool_results.iter().any(|r| r.name == TOOL) {
                MockModelResponse::from("CHANGE-SETTLED")
            } else {
                MockModelResponse {
                    tool_calls: vec![MockModelToolCall {
                        name: TOOL.into(),
                        input: Some(json!({"service":"api"})),
                        id: Some(CALL.into()),
                    }],
                    ..Default::default()
                }
            }
        });
        let sqlite = database.clone();
        let app = TestApp::named("native-client-3762")
            .with_tool(TOOL, tool(observed.clone()))
            .with_model(Arc::new(model) as SharedModel)
            .with_store(move |_| sqlite);
        let app = configure(app, observed.clone());
        let mut channels = routes(enforce_ownership);
        let runtime = TestRuntime::start(app).await;
        if adapter.is_some() {
            // Resolution rewrites a custom adapter's kind to the registry key `channel:<name>`
            // and runs its behavior inside the extension config scope, so neither the declared
            // kind nor the behavior pointer survives. The authored channel is the one whose
            // adapter is custom (non-HTTP).
            channels = runtime
                .bundle()
                .await
                .all_channels()
                .into_iter()
                .filter(|channel| {
                    channel
                        .adapter
                        .as_ref()
                        .is_some_and(|resolved| resolved.kind.starts_with("channel:"))
                })
                .collect();
            assert!(
                !channels.is_empty(),
                "the actual compiled channel declares this adapter behavior"
            );
        }
        let shared: SharedRuntime = runtime.runtime.clone();
        let channels = Arc::new(channels);
        let config = HostConfig::new(
            adam_runtime::RuntimeCompiledArtifactsSource::bundled(),
            shared.clone(),
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(adam_workflow::clock::SystemClock),
        )
        .with_mode(HostMode::Development);
        let config = if enforce_ownership {
            config.with_engine(runtime.engine.clone())
        } else {
            config
        };
        let state = Arc::new(AppState {
            manifest: runtime.artifacts.manifest.clone(),
            module_map: runtime.artifacts.module_map.clone(),
            all_channels: channels.clone(),
            preflight: Vec::new(),
            cross_channel_to: create_cross_channel_to_fn(
                shared.clone(),
                to_cross_channel_targets(&channels),
            ),
            attach_session: create_attach_session_fn(
                shared.clone(),
                SessionHandleMetadata::default(),
            ),
            wait_until_tracker: tokio_util::task::TaskTracker::new(),
            cron_token: "local-fixture-only".into(),
            agent_name: "native-client-3762".into(),
            config,
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, adam_host::dispatch::mount(state))
                .await
                .unwrap();
        });
        Self {
            runtime: Some(runtime),
            database,
            server: Some(server),
            host,
            observed,
            _directory: directory,
            _scope: scope,
        }
    }
    fn store(&self, session: Option<ClientSessionState>) -> Store {
        let mut options = ClientOptions::new(&self.host);
        options.headers = Some(HeadersValue::Static(vec![(HEADER.into(), "alice".into())]));
        // The selected production transport uses this no-proxy/no-redirect client.
        options.redirect = Some(RedirectPolicy::Follow);
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let client = Client::with_transport(
            options,
            Arc::new(ReqwestTransport::new(http)),
            Arc::new(TokioSleeper),
        );
        AgentStore::new(
            client.sessions.context(),
            default_message_reducer(),
            EveAgentStoreInit {
                initial_session: session,
                ..Default::default()
            },
        )
    }
    async fn history(&self, session: &str) -> Vec<Value> {
        let stream = self
            .runtime
            .as_ref()
            .unwrap()
            .runtime
            .get_event_snapshot(session, Default::default())
            .await
            .unwrap();
        let events = bounded(stream.take(2049).collect::<Vec<_>>()).await;
        assert!(events.len() <= 2048);
        events
            .into_iter()
            .map(|e| serde_json::to_value(e.unwrap()).unwrap())
            .collect()
    }
    async fn close(mut self) {
        if let Some(server) = self.server.take() {
            server.abort();
            let _ = server.await;
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown().await;
        }
        self.database.pool().close().await;
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            server.abort();
        }
    }
}

/// The pause between two looks of a test that waits for a state. Yielding instead re-read the
/// whole event history and step list thousands of times a second, which kept the binary busy
/// and starved the runs being waited for.
#[expect(
    clippy::disallowed_methods,
    reason = "a test's wait between two looks, outside durable workflow bodies"
)]
async fn poll_pause() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}
#[expect(
    clippy::disallowed_methods,
    reason = "native HTTP test host bounds an external operation outside durable workflow bodies"
)]
async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("bounded native3762 operation")
}
fn events(store: &Store) -> Vec<Value> {
    store
        .snapshot()
        .events
        .iter()
        .map(|e| serde_json::to_value(e).unwrap())
        .collect()
}
fn matching<'a>(events: &'a [Value], kind: &str) -> Vec<&'a Value> {
    events.iter().filter(|e| e["type"] == kind).collect()
}
fn part(store: &Store) -> EveDynamicToolPart {
    let snapshot = store.snapshot();
    let parts: Vec<_> = snapshot
        .data
        .messages
        .iter()
        .flat_map(|m| &m.parts)
        .filter_map(|p| match p {
            EveMessagePart::DynamicTool(p) if p.tool_call_id == CALL => Some(p.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(parts.len(), 1, "one projected original tool call");
    parts[0].clone()
}
async fn answerable(store: &Store, request: &str) {
    let snapshot = store.snapshot();
    assert_eq!(snapshot.status, EveAgentStoreStatus::Ready);
    assert!(snapshot.error.is_none(), "{:?}", snapshot.error);
    let part = part(store);
    assert_eq!(part.tool_name, TOOL);
    match &part.state {
        ToolPartState::ApprovalRequested { input, approval } => {
            assert_eq!(input, &json!({"service":"api"}));
            assert_eq!(approval.id, request);
            assert_eq!(approval.approved, None);
        }
        state => panic!("original request must remain answerable, got {state:?}"),
    }
    let metadata = part.tool_metadata.as_ref().unwrap().eve.as_ref().unwrap();
    assert_eq!(metadata.input_request.as_ref().unwrap().request_id, request);
    assert!(metadata.input_response.is_none());
    assert_eq!(
        bounded(store.cancel()).await.unwrap(),
        CancelTurnResult::NoActiveTurn
    );
    assert_eq!(store.snapshot().status, EveAgentStoreStatus::Ready);
}
fn response(request: &str, decision: &str) -> Vec<InputResponse> {
    vec![InputResponse {
        request_id: request.into(),
        option_id: Some(decision.into()),
        text: None,
    }]
}

#[expect(
    clippy::disallowed_methods,
    reason = "native HTTP test host bounds an external response submission outside durable workflow bodies"
)]
async fn refuse(fixture: &Fixture, store: &Store, session: &str, request: &str) -> String {
    let prefix = fixture.history(session).await;
    let start = store.snapshot().events.len();
    let models = fixture.observed.models.load(Ordering::SeqCst);
    let policies = fixture.observed.policies.lock().unwrap().len();
    let submitted = tokio::time::timeout(
        Duration::from_secs(20),
        store.respond(response(request, "approve"), RespondTurnOptions::default()),
    )
    .await;
    if submitted.is_err() {
        let native = fixture.history(session).await;
        let tail = &native[prefix.len()..];
        let outcomes: Vec<_> = matching(tail, "approval.candidate")
            .into_iter()
            .map(|e| e["data"]["outcome"].as_str().unwrap_or("unknown"))
            .collect();
        eprintln!(
            "native3762 refusal timeout: policy_delta={} model_delta={} effects={} candidate_outcomes={outcomes:?} event_types={:?}",
            fixture.observed.policies.lock().unwrap().len() - policies,
            fixture.observed.models.load(Ordering::SeqCst) - models,
            fixture.observed.effects.load(Ordering::SeqCst),
            tail.iter()
                .map(|e| e["type"].as_str().unwrap_or("unknown"))
                .collect::<Vec<_>>()
        );
    }
    submitted
        .expect("a submitted refusal must settle at the native waiting boundary")
        .unwrap();
    let all = events(store);
    let new = &all[start..];
    let candidates = matching(new, "approval.candidate");
    assert_eq!(candidates.len(), 2);
    assert_eq!(candidates[0]["data"]["outcome"], "pending");
    assert_eq!(candidates[1]["data"]["outcome"], "rejected");
    assert_eq!(candidates[1]["data"]["reason"], "Wrong responder.");
    for candidate in &candidates {
        assert_eq!(candidate["data"]["requestId"], request);
    }
    assert_eq!(new.last().unwrap()["type"], "session.waiting");
    assert_eq!(
        new.iter()
            .filter(|e| e["type"] == "approval.candidate" || e["type"] == "session.waiting")
            .map(|e| e["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![
            "approval.candidate",
            "approval.candidate",
            "session.waiting"
        ]
    );
    for kind in [
        "turn.started",
        "input.resolved",
        "approval.settled",
        "action.result",
    ] {
        assert!(matching(new, kind).is_empty(), "refusal emitted {kind}");
    }
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let observed = fixture.observed.policies.lock().unwrap().clone();
    assert_eq!(observed.len(), policies + 1);
    assert_eq!(
        observed.last().unwrap(),
        &PolicyObservation {
            request: request.into(),
            call: CALL.into(),
            requester: Some("alice".into()),
            responder: "alice".into(),
            decision: ApprovalResponseKind::Approve,
        }
    );
    let native = fixture.history(session).await;
    assert_eq!(
        &native[..prefix.len()],
        prefix.as_slice(),
        "original SQLite history prefix is immutable"
    );
    let durable = matching(&native[prefix.len()..], "approval.candidate");
    assert_eq!(durable.len(), 2);
    assert_eq!(
        durable[1], candidates[1],
        "client and actual SQLite describe same refused candidate"
    );
    let id = candidates[1]["data"]["candidateId"]
        .as_str()
        .unwrap()
        .to_string();
    answerable(store, request).await;
    id
}

async fn journey(fixture: &Fixture, decision: &str) {
    let page = fixture.store(None);
    bounded(page.send(
        UserContent::text("Prepare an authorized change."),
        SendTurnOptions::default(),
    ))
    .await
    .unwrap();
    let session = page.snapshot().session.unwrap().session_id;
    let initial = fixture.history(&session).await;
    let requests = matching(&initial, "input.requested");
    assert_eq!(requests.len(), 1);
    let requests = requests[0]["data"]["requests"].as_array().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["action"]["callId"], CALL);
    let request = requests[0]["requestId"].as_str().unwrap().to_string();
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    answerable(&page, &request).await;
    let first = refuse(fixture, &page, &session, &request).await;
    let second = refuse(fixture, &page, &session, &request).await;
    assert_ne!(first, second, "same page retry invokes a new candidate");
    let pending = part(&page);
    let before_reload = fixture.history(&session).await;
    page.reset();
    drop(page);
    let reload = fixture.store(Some(ClientSessionState {
        session_id: session.clone(),
        stream_index: 0,
    }));
    bounded(reload.resume()).await.unwrap();
    assert_eq!(
        part(&reload),
        pending,
        "fresh client rebuilds unanswered part from native SQLite stream"
    );
    assert_eq!(
        fixture.history(&session).await,
        before_reload,
        "GET/reload makes no new native event"
    );
    answerable(&reload, &request).await;
    let replayed = events(&reload);
    let rejected: Vec<_> = matching(&replayed, "approval.candidate")
        .into_iter()
        .filter(|e| e["data"]["outcome"] == "rejected" && e["data"]["requestId"] == request)
        .collect();
    assert_eq!(rejected.len(), 2);
    assert_eq!(
        rejected
            .iter()
            .map(|e| e["data"]["candidateId"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![first.as_str(), second.as_str()]
    );
    let third = refuse(fixture, &reload, &session, &request).await;
    assert_ne!(third, first);
    assert_ne!(third, second);
    let native_before_finish = fixture.history(&session).await;
    let models_before_finish = fixture.observed.models.load(Ordering::SeqCst);
    bounded(reload.respond(
        response(&request, decision),
        RespondTurnOptions {
            headers: Some(
                vec![(HEADER.into(), if decision == "approve" { "bob" } else { "alice" }.into())],
            ),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    assert_eq!(reload.snapshot().status, EveAgentStoreStatus::Ready);
    assert!(reload.snapshot().error.is_none());
    let all = fixture.history(&session).await;
    assert_eq!(
        &all[..native_before_finish.len()],
        native_before_finish.as_slice()
    );
    let final_events = &all[native_before_finish.len()..];
    let settled = matching(final_events, "approval.settled");
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0]["data"]["requestId"], request);
    assert_eq!(
        settled[0]["data"]["outcome"],
        if decision == "approve" {
            "approved"
        } else {
            "cancelled"
        }
    );
    let resolved = matching(final_events, "input.resolved");
    assert_eq!(resolved.len(), 1);
    let resolutions = resolved[0]["data"]["resolutions"].as_array().unwrap();
    assert_eq!(resolutions.len(), 1);
    assert_eq!(resolutions[0]["requestId"], request);
    assert_eq!(
        resolutions[0]["outcome"],
        if decision == "approve" {
            "approved"
        } else {
            "denied"
        }
    );
    let results = matching(final_events, "action.result");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["data"]["result"]["callId"], CALL);
    assert_eq!(
        results[0]["data"]["status"],
        if decision == "approve" {
            "completed"
        } else {
            "rejected"
        }
    );
    assert_eq!(
        fixture.observed.effects.load(Ordering::SeqCst),
        usize::from(decision == "approve")
    );
    assert_eq!(
        fixture.observed.models.load(Ordering::SeqCst),
        models_before_finish + 1
    );
    assert!(matching(&all, "session.failed").is_empty());
    assert!(matching(&all, "turn.failed").is_empty());
    assert!(
        matching(&all, "message.completed")
            .iter()
            .any(|e| e["data"]["message"] == "CHANGE-SETTLED")
    );
    assert!(part(&reload).is_settled());
    assert_eq!(
        matching(&all, "input.requested").len(),
        1,
        "the same original request survived the whole journey"
    );
    let policies = fixture.observed.policies.lock().unwrap().clone();
    assert_eq!(
        policies.len(),
        4,
        "three refusals and the final current response policy"
    );
    assert!(policies.iter().all(|p| p.request == request
        && p.call == CALL
        && p.requester.as_deref() == Some("alice")));
    assert_eq!(
        policies.last().unwrap().responder,
        if decision == "approve" {
            "bob"
        } else {
            "alice"
        }
    );
    assert_eq!(
        policies.last().unwrap().decision,
        if decision == "approve" {
            ApprovalResponseKind::Approve
        } else {
            ApprovalResponseKind::Cancel
        }
    );
    reload.reset();
}

async fn run(decision: &str) {
    let fixture = Fixture::start().await;
    let result = AssertUnwindSafe(journey(&fixture, decision))
        .catch_unwind()
        .await;
    fixture.close().await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_client_retry_reload_then_approve_executes_the_original_call_once() {
    run("approve").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_client_retry_reload_then_cancel_never_executes_the_original_call() {
    run("cancel").await;
}

#[path = "native_client_approval_retry_reload_3762/response_delivery.rs"]
mod response_delivery;

#[path = "native_client_approval_retry_reload_3762/proxy_response_delivery.rs"]
mod proxy_response_delivery;

#[path = "native_client_approval_retry_reload_3762/resumed_answer_cancel.rs"]
mod resumed_answer_cancel;

#[path = "native_client_approval_retry_reload_3762/unread_submission.rs"]
mod unread_submission;

#[path = "native_client_approval_retry_reload_3762/end_control.rs"]
mod end_control;

#[path = "native_client_approval_retry_reload_3762/delivery_outcomes.rs"]
mod delivery_outcomes;

#[path = "native_client_approval_retry_reload_3762/late_provider_settlement.rs"]
mod late_provider_settlement;
