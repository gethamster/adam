//! Integration tests: `tower::ServiceExt::oneshot` against a fake [`Runtime`], reusing
//! `adam-host`'s own fake-runtime test pattern (`crates/adam-host/tests/host.rs`) since
//! `adam-axum` has no route-handling logic of its own to test — only that nesting, the boxed
//! `tower::Service` wrapper, and streaming responses survive composition unchanged.

// This is ordinary test code driving a real clock, not a workflow body: the disallowed-methods
// lint (plan decision 14) targets `mod workflow_bodies` only.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::http::ChannelResponse;
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::routes::RouteDefinition;
use adam_channel::runtime::{
    EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime, SharedRuntime,
};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_compiler::manifest::CompiledAgentManifest;
use adam_compiler::module_map::CompiledModuleMap;
use adam_host::config::{HostConfig, HostMode};
use adam_host::state::AppState;
use adam_protocol::{GetEventStreamOptions, SessionCommand, SessionCommandResult, StreamEvent};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use futures::StreamExt;
use http_body_util::BodyExt;
use tower::{Service, ServiceExt};

type BoxError = adam_definitions::BoxError;

/// Same minimal fake as `adam-host`'s own tests: enough to answer session create/stream without a
/// durable engine.
#[derive(Default)]
struct FakeRuntime {
    sessions: Mutex<HashMap<String, ()>>,
}

#[async_trait]
impl Runtime for FakeRuntime {
    async fn create_session(&self, _input: RunInput) -> Result<RunHandle, BoxError> {
        let id = adam_protocol::ulid::create_ulid();
        self.sessions.lock().unwrap().insert(id.clone(), ());
        Ok(RunHandle {
            session_id: id,
            events: futures::stream::empty().boxed() as EventStream,
        })
    }
    async fn dispatch_continuation(
        &self,
        _continuation_token: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("FakeRuntime does not support dispatch_continuation".into())
    }
    async fn dispatch_session(
        &self,
        _session_id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("FakeRuntime does not support dispatch_session".into())
    }
    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        Ok(None)
    }
    async fn get_event_stream(
        &self,
        session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        if !self.sessions.lock().unwrap().contains_key(session_id) {
            return Err("unknown session".into());
        }
        Ok(futures::stream::empty::<Result<StreamEvent, BoxError>>().boxed())
    }
    async fn get_stream_tail_index(&self, session_id: &str) -> Result<i64, BoxError> {
        if self.sessions.lock().unwrap().contains_key(session_id) {
            Ok(-1)
        } else {
            Err("unknown session".into())
        }
    }
}

/// A channel with one route that streams three NDJSON-shaped chunks with a delay between each —
/// enough to prove `adam-axum`'s nesting does not buffer the body before forwarding it.
fn streaming_test_channel() -> adam_channel::compiled_channel::Channel {
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_channel::routes::get;
    let routes = vec![get("/slow-stream", |_request, _args| async {
        let body = futures::stream::iter(vec![
            Ok::<Bytes, BoxError>(Bytes::from_static(b"{\"n\":1}\n")),
            Ok(Bytes::from_static(b"{\"n\":2}\n")),
            Ok(Bytes::from_static(b"{\"n\":3}\n")),
        ])
        .then(|chunk| async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            chunk
        })
        .boxed();
        Ok(ChannelResponse::stream(StatusCode::OK, body)
            .with_header("content-type", "application/x-ndjson")
            .with_header("x-adam-axum-test", "streamed"))
    })];
    define_channel(ChannelDefinition::<()>::new(routes))
}

fn resolve_bare_channel(
    name: &str,
    channel: adam_channel::compiled_channel::Channel,
) -> Vec<ResolvedChannelDefinition> {
    channel
        .routes
        .iter()
        .map(|route| match route {
            RouteDefinition::Http(http) => ResolvedChannelDefinition {
                name: name.to_string(),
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
                logical_path: format!("channels/{name}.rs"),
                source_id: format!("channels/{name}"),
                export_name: None,
            },
            RouteDefinition::WebSocket(_) => unreachable!("this test channel has no WS routes"),
        })
        .collect()
}

fn test_manifest() -> Arc<CompiledAgentManifest> {
    use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
    use adam_compiler::model_catalog::BuiltInModelCatalog;
    use adam_compiler::testing::test_framework_registry;
    use adam_discover::module_grammar::ModuleGrammar;
    let grammar = ModuleGrammar::eve();
    let registry = test_framework_registry(&grammar);
    let catalog = BuiltInModelCatalog::new();
    let mut input = CompileFromMemoryInput::model(adam_definitions::agent::DEFAULT_AGENT_MODEL_ID);
    input.name = Some("nest-test-agent".into());
    let result =
        compile_from_memory(&registry, &catalog, input).expect("memory-compiled manifest is valid");
    Arc::new(result.manifest)
}

async fn test_router() -> axum::Router {
    let runtime: SharedRuntime = Arc::new(FakeRuntime::default());
    let mut all_channels = resolve_bare_channel(
        "eve",
        adam_channel_eve::channel::eve_channel(adam_channel_eve::types::EveChannelInput::new(
            vec![adam_channel_auth::none()],
        )),
    );
    all_channels.extend(resolve_bare_channel("streamer", streaming_test_channel()));
    let all_channels = Arc::new(all_channels);
    let cross_channel_to =
        create_cross_channel_to_fn(runtime.clone(), to_cross_channel_targets(&all_channels));
    let attach_session =
        create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default());
    let clock: adam_workflow::SharedClock = Arc::new(adam_workflow::clock::SystemClock);
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let config = HostConfig::new(
        adam_runtime::RuntimeCompiledArtifactsSource::bundled(),
        runtime,
        bind_addr,
        clock,
    )
    .with_mode(HostMode::Production);
    let state = Arc::new(AppState {
        manifest: test_manifest(),
        module_map: Arc::new(CompiledModuleMap::default()),
        all_channels,
        preflight: Vec::new(),
        cross_channel_to,
        attach_session,
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "test-cron-token".into(),
        agent_name: "nest-test-agent".into(),
        config,
    });
    adam_host::dispatch::mount(state)
}

#[tokio::test]
async fn nest_at_a_path_prefix_forwards_headers_unchanged() {
    let inner = test_router().await;
    let app = adam_axum::nest_at("/api/adam", inner);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/adam/slow-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("x-adam-axum-test").unwrap(),
        "streamed"
    );
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/x-ndjson"
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n".as_slice());
}

#[tokio::test]
async fn nest_at_root_serves_the_inner_router_at_its_own_paths() {
    let inner = test_router().await;
    let app = adam_axum::nest_at("/", inner);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/slow-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_nested_route_that_does_not_exist_falls_through_to_404() {
    let inner = test_router().await;
    let app = adam_axum::nest_at("/api/adam", inner);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/adam/no-such-route")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_streaming_response_is_not_buffered_before_the_first_chunk_arrives() {
    let inner = test_router().await;
    let app = adam_axum::nest_at("/api/adam", inner);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/adam/slow-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // Each source chunk is delayed 30ms; all three would take ~90ms if forced through
    // sequentially. Reading just the first frame must resolve well before that, proving the
    // nested router streams rather than buffering the whole body before responding.
    let mut body = response.into_body().into_data_stream();
    let first_chunk = tokio::time::timeout(Duration::from_millis(70), body.next())
        .await
        .expect("the first chunk must arrive before the whole body would have buffered")
        .expect("a chunk")
        .unwrap();
    assert_eq!(&first_chunk[..], b"{\"n\":1}\n");
}

#[tokio::test]
async fn boxed_tower_service_answers_the_same_way_as_the_router() {
    let inner = test_router().await;
    let app = adam_axum::nest_at("/api/adam", inner);
    let mut service = adam_axum::into_tower_service(app);

    let response = service
        .ready()
        .await
        .unwrap()
        .call(
            Request::builder()
                .uri("/api/adam/slow-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn adam_service_wrapper_delegates_to_the_router() {
    let inner = test_router().await;
    let mut service = adam_axum::AdamService::new(adam_axum::nest_at("/api/adam", inner));

    let response = service
        .ready()
        .await
        .unwrap()
        .call(
            Request::builder()
                .uri("/api/adam/slow-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn nest_onto_an_existing_app_router_keeps_the_app_s_own_routes() {
    let inner = test_router().await;
    let outer = axum::Router::new().route("/app-health", axum::routing::get(|| async { "ok" }));
    let app = adam_axum::nest::nest_onto(outer, "/api/adam", inner);

    let own_route = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/app-health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(own_route.status(), StatusCode::OK);

    let nested_route = app
        .oneshot(
            Request::builder()
                .uri("/api/adam/slow-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nested_route.status(), StatusCode::OK);
}

/// The reserved `/eve/v1/*` surface `adam-host` always mounts (health, info, ...) must keep
/// answering once nested under a prefix — this is the actual case `adam-axum` exists for: an
/// embedding app's own routes live above `/api/adam`, adam's wire-compatible routes live below
/// it, unchanged.
#[tokio::test]
async fn eve_reserved_routes_still_answer_through_a_nested_mount() {
    let inner = test_router().await;
    let app = adam_axum::nest_at("/api/adam", inner);
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/adam/eve/v1/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}
