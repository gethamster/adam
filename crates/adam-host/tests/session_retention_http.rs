//! Real axum dispatch → history ownership → native run metadata → SessionRuntime read admission.
mod support;

#[path = "../../adam-session/tests/support/bundle.rs"]
mod bundle;

use adam_channel::invocation::{SESSION_OWNER_ATTRIBUTE, invocation_owner_key};
use adam_channel_auth::AuthFn;
use adam_protocol::{SessionAuthContext, StreamEvent, create_message_completed_event};
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{
    Engine, EngineConfig, MemoryStore, RunRetention, SharedStore, SqliteStore, StartOptions,
    WorkflowRegistry,
};
use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use support::*;

const PRIVATE: &str = "owned-history-retention-fixture-4242";

fn principal(name: &str) -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "retention-test".into(),
        issuer: None,
        principal_id: name.into(),
        principal_type: if name == "anonymous" {
            "anonymous"
        } else {
            "user"
        }
        .into(),
        subject: None,
    }
}

fn state(engine: Arc<Engine>, enforce_ownership: bool) -> Arc<AppState> {
    let runtime: SharedRuntime =
        SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
    state_with_runtime(engine, runtime, enforce_ownership)
}

fn state_with_runtime(
    engine: Arc<Engine>,
    runtime: SharedRuntime,
    enforce_ownership: bool,
) -> Arc<AppState> {
    let auth = AuthFn::new(|request| {
        let caller = principal(request.header("x-test-owner").unwrap_or("owner"));
        async move { Ok(Some(caller)) }
    });
    let channels = Arc::new(resolve(
        "eve",
        eve_channel(EveChannelInput::new(vec![auth]).enforce_session_ownership(enforce_ownership)),
    ));
    Arc::new(AppState {
        manifest: test_manifest(),
        module_map: Arc::default(),
        preflight: Vec::new(),
        cross_channel_to: create_cross_channel_to_fn(
            runtime.clone(),
            to_cross_channel_targets(&channels),
        ),
        attach_session: create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default()),
        all_channels: channels,
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "owned-retention-test-cron".into(),
        agent_name: "retention-test".into(),
        config: HostConfig::new(
            adam_runtime::RuntimeCompiledArtifactsSource::bundled(),
            runtime,
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(adam_workflow::SystemClock),
        )
        .with_engine(engine),
    })
}

async fn get(state: Arc<AppState>, id: &str, owner: &str, tail: bool) -> axum::response::Response {
    get_query(
        state,
        id,
        owner,
        if tail { "?includeTailIndex=1" } else { "" },
    )
    .await
}

async fn get_query(
    state: Arc<AppState>,
    id: &str,
    owner: &str,
    query: &str,
) -> axum::response::Response {
    adam_host::dispatch::mount(state)
        .oneshot(
            Request::get(format!("/eve/v1/session/{id}/stream{query}"))
                .header("x-test-owner", owner)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn message(
    state: Arc<AppState>,
    id: &str,
    owner: &str,
    body: JsonValue,
) -> (StatusCode, String) {
    let response = adam_host::dispatch::mount(state)
        .oneshot(
            Request::post(format!("/eve/v1/session/{id}"))
                .header("x-test-owner", owner)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

async fn stores() -> Vec<(SharedStore, Option<tempfile::TempDir>)> {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = SqliteStore::open(directory.path().join("retention.db"))
        .await
        .unwrap();
    vec![
        (Arc::new(MemoryStore::new()), None),
        (Arc::new(sqlite), Some(directory)),
    ]
}

#[tokio::test]
async fn expired_history_is_gone_only_for_its_owner_before_http_stream_headers() {
    for (store, _directory) in stores().await {
        let registry = WorkflowRegistry::new();
        registry.register_fn("retention-fixture", |_, _| {
            Box::pin(async { Ok(JsonValue::Null) })
        });
        let engine = Engine::new(
            store.clone(),
            registry,
            EngineConfig::for_deployment("history-retention-test"),
        );
        let app = state(engine.clone(), true);
        for retention in [RunRetention::Zero, RunRetention::Default] {
            let run = engine
                .start(
                    "retention-fixture",
                    json!({"request":PRIVATE}),
                    StartOptions {
                        retention: Some(retention),
                        attributes: BTreeMap::from([
                            (
                                SESSION_OWNER_ATTRIBUTE.into(),
                                invocation_owner_key(Some(&principal("owner"))),
                            ),
                            ("$eve.title".into(), PRIVATE.into()),
                        ]),
                        execution_context: Some(json!({"request":PRIVATE})),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let metadata = engine.store().get_run_metadata(run.run_id()).await.unwrap();
            assert_eq!(metadata.attributes.len(), 1);
            assert!(metadata.attributes.contains_key(SESSION_OWNER_ATTRIBUTE));
            let mut line = serde_json::to_vec(&StreamEvent {
                body: create_message_completed_event(None, Some(PRIVATE.into()), 0, 0, "turn-1"),
                meta: None,
            })
            .unwrap();
            line.push(b'\n');
            let stream_name = adam_workflow::stream_name(None);
            store
                .stream_write(run.run_id(), &stream_name, vec![Bytes::from(line)])
                .await
                .unwrap();
            store
                .stream_close(run.run_id(), &stream_name)
                .await
                .unwrap();
            // Zero is terminal retention: active content stays readable to the owner.
            for tail in [false, true] {
                let response = get(app.clone(), run.run_id(), "owner", tail).await;
                assert_eq!(response.status(), StatusCode::OK);
                assert!(
                    String::from_utf8(
                        response
                            .into_body()
                            .collect()
                            .await
                            .unwrap()
                            .to_bytes()
                            .to_vec()
                    )
                    .unwrap()
                    .contains(PRIVATE)
                );
            }
            engine.drive(run.run_id()).await.unwrap();
            for owner in ["other", "anonymous"] {
                for tail in [false, true] {
                    let response = get(app.clone(), run.run_id(), owner, tail).await;
                    assert_eq!(response.status(), StatusCode::FORBIDDEN);
                    assert!(response.headers().get("x-eve-stream-format").is_none());
                    let body = response.into_body().collect().await.unwrap().to_bytes();
                    assert!(!String::from_utf8_lossy(&body).contains(PRIVATE));
                }
            }
            for tail in [false, true] {
                let response = get(app.clone(), run.run_id(), "owner", tail).await;
                if retention == RunRetention::Zero {
                    assert_eq!(response.status(), StatusCode::GONE);
                    assert_eq!(response.headers()["cache-control"], "no-store");
                    for name in [
                        "x-eve-session-id",
                        "x-eve-stream-format",
                        "x-eve-stream-version",
                        "x-eve-stream-tail-index",
                    ] {
                        assert!(response.headers().get(name).is_none(), "{name}");
                    }
                    let body = response.into_body().collect().await.unwrap().to_bytes();
                    assert_eq!(
                        serde_json::from_slice::<JsonValue>(&body).unwrap(),
                        json!({"ok":false,"code":"session_expired","error":"Session history is no longer available."})
                    );
                } else {
                    assert_eq!(response.status(), StatusCode::OK);
                    assert!(
                        String::from_utf8(
                            response
                                .into_body()
                                .collect()
                                .await
                                .unwrap()
                                .to_bytes()
                                .to_vec()
                        )
                        .unwrap()
                        .contains(PRIVATE)
                    );
                }
            }
            if retention == RunRetention::Zero {
                // History alone uses tombstone metadata; ordinary command ownership still
                // uses the original expiry-rejecting invocation lookup.
                let command = adam_host::dispatch::mount(app.clone())
                    .oneshot(
                        Request::post(format!("/eve/v1/session/{}/cancel", run.run_id()))
                            .header("x-test-owner", "owner")
                            .header("content-type", "application/json")
                            .body(Body::from("{}"))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(command.status(), StatusCode::FORBIDDEN);
            }
        }
        // Authenticated unknown history remains 404 with either ownership mode.
        for enforce in [false, true] {
            for tail in [false, true] {
                let response =
                    get(state(engine.clone(), enforce), "missing-run", "owner", tail).await;
                assert_eq!(response.status(), StatusCode::NOT_FOUND);
                assert_eq!(response.headers()["cache-control"], "no-store");
            }
        }
    }
}

#[tokio::test]
async fn private_session_creation_selects_zero_and_expires_through_actual_http_history() {
    bundle::install_bundle().await;
    for (store, _directory) in stores().await {
        let registry = WorkflowRegistry::new();
        // The stand-in entry ends the Session without a model turn. A completed Session must
        // carry a verified terminal ready, which only a real turn writes, so it ends failed:
        // a terminal Session all the same, which is what expires its private history.
        registry.register_fn(
            adam_protocol::stable_workflow_names::workflow_entry_workflow_id(),
            |_, _| {
                Box::pin(async {
                    Err(adam_workflow::WorkflowError::Failed(
                        adam_workflow::StructuredError::new("stand-in entry ends the Session"),
                    ))
                })
            },
        );
        let engine = Engine::new(
            store,
            registry,
            EngineConfig::for_deployment("private-retention-test"),
        );
        let runtime = SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default());
        let mut input = RunInput::new(
            adam_channel::adapter::ChannelAdapter::bare("http"),
            None,
            adam_channel::runtime::RunInputMessage {
                message: Some(adam_protocol::UserContent::Text(PRIVATE.into())),
                ..Default::default()
            },
            adam_protocol::RunMode::Conversation,
        );
        input.audience_auth = Some(Some(principal("owner")));
        let created = runtime.create_session(input).await.unwrap();
        let id = created.session_id.clone();
        drop(created.events);
        let stored = engine.store().get_run(&id).await.unwrap();
        assert_eq!(stored.retention, RunRetention::Zero);
        assert!(stored.input.to_string().contains(PRIVATE));
        engine.drive(&id).await.unwrap();
        let app = state_with_runtime(engine, runtime, true);
        for tail in [false, true] {
            let denied = get(app.clone(), &id, "other", tail).await;
            assert_eq!(denied.status(), StatusCode::FORBIDDEN);
            let expired = get(app.clone(), &id, "owner", tail).await;
            assert_eq!(expired.status(), StatusCode::GONE);
            assert!(expired.headers().get("x-eve-stream-format").is_none());
            assert_eq!(
                serde_json::from_slice::<JsonValue>(
                    &expired.into_body().collect().await.unwrap().to_bytes()
                )
                .unwrap()["code"],
                "session_expired"
            );
        }
        // A message or an answer to the ended session: its owner hears that it ended and can go
        // on in a new one. Nobody else learns that it existed, and none of its content returns.
        for body in [
            json!({"message":"more"}),
            json!({"inputResponses":[{"requestId":"question-1","optionId":"yes"}]}),
        ] {
            let (status, text) = message(app.clone(), &id, "owner", body.clone()).await;
            assert_eq!(status, StatusCode::CONFLICT, "{text}");
            assert_eq!(
                serde_json::from_str::<JsonValue>(&text).unwrap(),
                json!({"code":"session_not_active","error":"The session is no longer active.","ok":false})
            );
            for (id, caller) in [
                (id.as_str(), "other"),
                (id.as_str(), "anonymous"),
                ("missing-run", "owner"),
            ] {
                let (status, text) = message(app.clone(), id, caller, body.clone()).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{caller} {id}: {text}");
                assert_eq!(
                    serde_json::from_str::<JsonValue>(&text).unwrap()["error"],
                    "Session access denied."
                );
            }
        }
    }
}

struct ObservedRuntime {
    inner: SharedRuntime,
    tail_calls: AtomicUsize,
    stream_calls: AtomicUsize,
    fail_tail: AtomicBool,
    fail_stream: AtomicBool,
}

#[async_trait]
impl Runtime for ObservedRuntime {
    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        self.inner.create_session(input).await
    }
    async fn dispatch_continuation(
        &self,
        token: &str,
        command: adam_protocol::SessionCommand,
    ) -> Result<adam_protocol::SessionCommandResult, BoxError> {
        self.inner.dispatch_continuation(token, command).await
    }
    async fn dispatch_session(
        &self,
        id: &str,
        command: adam_protocol::SessionCommand,
    ) -> Result<adam_protocol::SessionCommandResult, BoxError> {
        self.inner.dispatch_session(id, command).await
    }
    async fn resolve_continuation(
        &self,
        token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        self.inner.resolve_continuation(token).await
    }
    async fn get_event_stream(
        &self,
        id: &str,
        options: adam_protocol::GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.stream_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_stream.load(Ordering::SeqCst) {
            return Err(Box::new(adam_workflow::WorldError::Storage(PRIVATE.into())));
        }
        self.inner.get_event_stream(id, options).await
    }
    async fn get_stream_tail_index(&self, id: &str) -> Result<i64, BoxError> {
        self.tail_calls.fetch_add(1, Ordering::SeqCst);
        if self.fail_tail.load(Ordering::SeqCst) {
            return Err(Box::new(adam_workflow::WorldError::Storage(PRIVATE.into())));
        }
        self.inner.get_stream_tail_index(id).await
    }
    async fn get_event_snapshot(
        &self,
        id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        self.inner.get_event_snapshot(id, options).await
    }
}

#[tokio::test]
async fn reconnect_validates_without_tail_and_read_failures_never_start_http_streaming() {
    for (store, _directory) in stores().await {
        let engine = Engine::new(
            store.clone(),
            WorkflowRegistry::new(),
            EngineConfig::for_deployment("cheap-history-test"),
        );
        let run = engine
            .start(
                "unexecuted",
                JsonValue::Null,
                StartOptions {
                    attributes: BTreeMap::from([(
                        SESSION_OWNER_ATTRIBUTE.into(),
                        invocation_owner_key(Some(&principal("owner"))),
                    )]),
                    allow_reserved_attributes: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        store
            .stream_close(run.run_id(), &adam_workflow::stream_name(None))
            .await
            .unwrap();
        let observed = Arc::new(ObservedRuntime {
            inner: SessionRuntime::new(engine.clone(), SessionRuntimeConfig::default()),
            tail_calls: AtomicUsize::new(0),
            stream_calls: AtomicUsize::new(0),
            fail_tail: AtomicBool::new(true),
            fail_stream: AtomicBool::new(false),
        });
        let app = state_with_runtime(engine, observed.clone(), true);
        for query in ["", "?startIndex=0", "?startIndex=-1"] {
            let response = get_query(app.clone(), run.run_id(), "owner", query).await;
            assert_eq!(response.status(), StatusCode::OK);
            response.into_body().collect().await.unwrap();
        }
        assert_eq!(observed.tail_calls.load(Ordering::SeqCst), 0);
        assert_eq!(observed.stream_calls.load(Ordering::SeqCst), 3);
        observed.stream_calls.store(0, Ordering::SeqCst);
        let tail_failure = get(app.clone(), run.run_id(), "owner", true).await;
        assert_eq!(tail_failure.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            observed.stream_calls.load(Ordering::SeqCst),
            0,
            "failed explicit-tail lookup must open no reader"
        );
        assert!(tail_failure.headers().get("x-eve-stream-format").is_none());
        assert!(
            !String::from_utf8_lossy(&tail_failure.into_body().collect().await.unwrap().to_bytes())
                .contains(PRIVATE)
        );
        observed.fail_stream.store(true, Ordering::SeqCst);
        let open_failure = get(app.clone(), run.run_id(), "owner", false).await;
        assert_eq!(open_failure.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(open_failure.headers().get("x-eve-stream-format").is_none());
        assert!(
            !String::from_utf8_lossy(&open_failure.into_body().collect().await.unwrap().to_bytes())
                .contains(PRIVATE)
        );
    }
}
