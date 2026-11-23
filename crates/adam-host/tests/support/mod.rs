//! Shared harness for the channel-dispatch test binaries: a recording `Runtime`, an in-memory
//! `AppState`, and helpers for authoring one-route channels.
#![allow(dead_code, unused_imports)]

pub use std::net::SocketAddr;
pub use std::sync::Arc;

pub use adam_channel::cross_channel_receive::{
    CrossChannelSendOptions, create_cross_channel_to_fn, to_cross_channel_targets,
};
pub use adam_channel::define_channel::{ChannelDefinition, define_channel};
pub use adam_channel::http::ChannelResponse;
pub use adam_channel::resolved::ResolvedChannelDefinition;
pub use adam_channel::routes::{RouteDefinition, RouteHandlerArgs, WebSocketRouteHooks, post, ws};
pub use adam_channel::runtime::{
    EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime, SharedRuntime,
};
pub use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
pub use adam_channel_auth::none as no_auth;
pub use adam_channel_eve::channel::eve_channel;
pub use adam_channel_eve::types::EveChannelInput;
pub use adam_compiler::manifest::CompiledAgentManifest;
pub use adam_compiler::module_map::CompiledModuleMap;
pub use adam_host::config::{HostConfig, HostMode};
pub use adam_host::state::AppState;
pub use adam_protocol::{
    GetEventStreamOptions, ResetSessionResult, SessionAuthContext, SessionCommand,
    SessionCommandResult, SessionMaintenanceResult, SessionSendCommandResult,
};
pub use async_trait::async_trait;
pub use axum::body::Body;
pub use axum::http::{Request, StatusCode};
pub use futures::StreamExt;
pub use http_body_util::BodyExt;
pub use parking_lot::Mutex;
pub use serde_json::{Value as JsonValue, json};
pub use tower::ServiceExt;

pub type BoxError = adam_definitions::BoxError;

/// Records every continuation command and answers with a scripted result (eve's
/// `createRuntime({ dispatchContinuation: vi.fn().mockResolvedValue(…) })`).
#[derive(Default)]
pub struct RecordingRuntime {
    pub modern_receive: bool,
    pub continuations: Mutex<Vec<(String, SessionCommand)>>,
    pub answer: Mutex<Option<SessionCommandResult>>,
}

#[async_trait]
impl Runtime for RecordingRuntime {
    fn supports_delivery_publication(&self) -> bool {
        self.modern_receive
    }
    async fn create_session(&self, _input: RunInput) -> Result<RunHandle, BoxError> {
        Ok(RunHandle {
            session_id: "sess_created".into(),
            events: futures::stream::empty().boxed() as EventStream,
        })
    }

    async fn dispatch_continuation(
        &self,
        continuation_token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        self.continuations
            .lock()
            .push((continuation_token.to_string(), command));
        self.answer
            .lock()
            .clone()
            .ok_or_else(|| "no scripted continuation answer".into())
    }

    async fn dispatch_session(
        &self,
        _session_id: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("unused".into())
    }

    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        Ok(None)
    }

    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        Ok(futures::stream::empty().boxed())
    }

    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        Ok(-1)
    }
}

/// Resolves a bare channel into its route entries the way `adam-runtime` does.
pub fn resolve(
    name: &str,
    channel: adam_channel::compiled_channel::Channel,
) -> Vec<ResolvedChannelDefinition> {
    channel
        .routes
        .iter()
        .map(|route| {
            let (method, url_path, handler, websocket) = match route {
                RouteDefinition::Http(http) => (
                    http.method.into(),
                    http.path.clone(),
                    Some(http.handler.clone()),
                    None,
                ),
                RouteDefinition::WebSocket(socket) => (
                    adam_definitions::channel::ChannelRouteMethod::Websocket,
                    socket.path.clone(),
                    None,
                    Some(socket.handler.clone()),
                ),
            };
            ResolvedChannelDefinition {
                name: name.to_string(),
                method,
                url_path,
                cors: channel.cors.clone(),
                fetch: handler.clone().unwrap_or_else(|| {
                    adam_channel::routes::route_handler(|_, _| async {
                        Ok(ChannelResponse::new(StatusCode::NOT_FOUND))
                    })
                }),
                handler,
                websocket,
                receive: channel.receive.clone(),
                definition: Some(channel.clone()),
                adapter: Some(channel.adapter.clone()),
                turn_policy: channel.turn_policy,
                logical_path: format!("channels/{name}.rs"),
                source_id: format!("channels/{name}"),
                export_name: None,
            }
        })
        .collect()
}

pub fn test_manifest() -> Arc<CompiledAgentManifest> {
    use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
    use adam_compiler::model_catalog::BuiltInModelCatalog;
    use adam_compiler::testing::test_framework_registry;
    use adam_discover::module_grammar::ModuleGrammar;
    let grammar = ModuleGrammar::eve();
    let registry = test_framework_registry(&grammar);
    let catalog = BuiltInModelCatalog::new();
    let mut input = CompileFromMemoryInput::model(adam_definitions::agent::DEFAULT_AGENT_MODEL_ID);
    input.name = Some("test-agent".into());
    Arc::new(
        compile_from_memory(&registry, &catalog, input)
            .expect("memory-compiled manifest is valid")
            .manifest,
    )
}

pub fn test_state(
    runtime: Arc<RecordingRuntime>,
    channels: Vec<ResolvedChannelDefinition>,
) -> Arc<AppState> {
    test_state_with_mode(runtime, channels, HostMode::Production)
}

/// [`test_state`] for a host in `mode` (an `adam dev` worker runs `Development`).
pub fn test_state_with_mode(
    runtime: Arc<RecordingRuntime>,
    channels: Vec<ResolvedChannelDefinition>,
    mode: HostMode,
) -> Arc<AppState> {
    let runtime: SharedRuntime = runtime;
    let mut all_channels = resolve("eve", eve_channel(EveChannelInput::new(vec![no_auth()])));
    all_channels.extend(channels);
    let all_channels = Arc::new(all_channels);
    let cross_channel_to =
        create_cross_channel_to_fn(runtime.clone(), to_cross_channel_targets(&all_channels));
    let attach_session =
        create_attach_session_fn(runtime.clone(), SessionHandleMetadata::default());
    let clock: adam_workflow::SharedClock = Arc::new(adam_workflow::clock::SystemClock);
    let config = HostConfig::new(
        adam_runtime::RuntimeCompiledArtifactsSource::bundled(),
        runtime,
        "127.0.0.1:0".parse().unwrap(),
        clock,
    )
    .with_mode(mode);
    Arc::new(AppState {
        manifest: test_manifest(),
        module_map: Arc::new(CompiledModuleMap::default()),
        all_channels,
        preflight: Vec::new(),
        cross_channel_to,
        attach_session,
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "test-cron-token".into(),
        agent_name: "test-agent".into(),
        config,
    })
}

/// A behaviorless authored channel with one `POST path` route.
pub fn post_channel<F, Fut>(path: &str, handler: F) -> adam_channel::compiled_channel::Channel
where
    F: Fn(adam_channel::http::ChannelRequest, RouteHandlerArgs) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<ChannelResponse, BoxError>> + Send + 'static,
{
    define_channel(ChannelDefinition::<()>::new(vec![post(
        path.to_string(),
        handler,
    )]))
}

pub async fn post_to(state: Arc<AppState>, path: &str) -> (StatusCode, Vec<u8>) {
    let router = adam_host::dispatch::mount(state);
    let response = router
        .oneshot(
            Request::post(path)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, body)
}

pub fn app_auth() -> SessionAuthContext {
    SessionAuthContext {
        attributes: Default::default(),
        authenticator: "app".into(),
        issuer: None,
        principal_id: "p".into(),
        principal_type: "user".into(),
        subject: None,
    }
}
