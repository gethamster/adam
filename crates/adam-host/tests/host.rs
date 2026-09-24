//! Integration tests: `tower::ServiceExt::oneshot` against a fake [`Runtime`] implementation.
//!
//! Builds an [`AppState`] directly from a hand-assembled resolved channel set (the real
//! `channels/eve` handlers, resolved without going through the compiler/module-map pipeline) so
//! these tests exercise the host boundary — axum routing, header/body conversion, CORS
//! derivation, cron auth, dev routes, WS upgrade — without needing a full compiled agent crate.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::routes::RouteDefinition;
use adam_channel::runtime::{
    EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime, SharedRuntime,
};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::none as no_auth;
use adam_channel_eve::channel::eve_channel;
use adam_channel_eve::types::EveChannelInput;
use adam_compiler::manifest::{
    CompiledAgentManifest, CompiledChannelPreflightDefinition, OptionsMethod,
};
use adam_compiler::module_map::CompiledModuleMap;
use adam_host::config::{HostConfig, HostMode};
use adam_host::state::AppState;
use adam_protocol::{
    EVE_SESSION_ID_HEADER, EVE_STREAM_FORMAT_HEADER, EVE_STREAM_TAIL_INDEX_HEADER,
    EVE_STREAM_VERSION_HEADER, GetEventStreamOptions, SessionCommand, SessionCommandResult,
    StreamEvent,
};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::StreamExt;
use http_body_util::BodyExt;
use tower::ServiceExt;

type BoxError = adam_definitions::BoxError;

/// A [`Runtime`] that only ever creates empty in-memory sessions — enough to exercise the HTTP
/// boundary without a durable engine.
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

/// Resolves a bare [`adam_channel::compiled_channel::Channel`] into
/// [`ResolvedChannelDefinition`]s the way `adam-runtime` does, without a compiled manifest or
/// module map — every real route handler on the channel, addressable exactly as it would be once
/// resolved from a compiled agent.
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
            RouteDefinition::WebSocket(ws) => ResolvedChannelDefinition {
                name: name.to_string(),
                method: adam_definitions::channel::ChannelRouteMethod::Websocket,
                url_path: ws.path.clone(),
                cors: channel.cors.clone(),
                fetch: adam_channel::routes::route_handler(|_, _| async {
                    Ok(adam_channel::http::json_error(
                        StatusCode::NOT_FOUND,
                        "WebSocket-only route.",
                    ))
                }),
                handler: None,
                websocket: Some(ws.handler.clone()),
                receive: channel.receive.clone(),
                definition: Some(channel.clone()),
                adapter: Some(channel.adapter.clone()),
                turn_policy: channel.turn_policy,
                logical_path: format!("channels/{name}.rs"),
                source_id: format!("channels/{name}"),
                export_name: None,
            },
        })
        .collect()
}

/// A single GET WebSocket-only channel used to test the WS upgrade path.
fn ws_echo_channel() -> adam_channel::compiled_channel::Channel {
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_channel::routes::{WebSocketRouteHooks, ws};
    let routes = vec![ws("/ws-echo", |_request, _args| async {
        Ok(
            WebSocketRouteHooks::default().on_message(|peer, message| async move {
                peer.send(message.data);
                Ok(())
            }),
        )
    })];
    define_channel(ChannelDefinition::<()>::new(routes))
}

/// A user-authored channel with a permissive CORS policy; the derived `OPTIONS` preflight route
/// should answer with the origin/method/header set `compiler/channel-route-plan.rs` computed.
fn cors_test_channel() -> adam_channel::compiled_channel::Channel {
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_channel::routes::get;
    use adam_definitions::channel::{
        ChannelCors, ChannelCorsOptions, CorsOrigin, Star, WildcardOrList,
    };
    let routes = vec![get("/webhook", |_, _| async {
        Ok(adam_channel::http::ChannelResponse::ok_json(
            &serde_json::json!({"ok": true}),
        ))
    })];
    let cors = ChannelCors::Options(ChannelCorsOptions {
        origin: Some(CorsOrigin::Any(Star)),
        methods: Some(WildcardOrList::List(vec!["GET".into()])),
        allow_headers: Some(WildcardOrList::Wildcard(Star)),
        ..Default::default()
    });
    define_channel(ChannelDefinition::<()>::new(routes).cors(cors))
}

/// Minimal, fully valid, otherwise-empty compiled manifest (no tools/skills/schedules) —
/// everything the host reads off it outside the channel route plan defaults harmlessly.
fn test_manifest() -> Arc<CompiledAgentManifest> {
    // Goes through the real discover/compile-from-memory path (framework defaults: sandbox,
    // `channels/eve`, `channels/home`, ...) so the manifest is structurally valid without having
    // to hand-satisfy every `deny_unknown_fields` requirement by construction. The manifest's own
    // (stubbed) `channels/eve` entry is never resolved here — `test_state` supplies the real
    // handlers directly as `all_channels`.
    use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
    use adam_compiler::model_catalog::BuiltInModelCatalog;
    use adam_compiler::testing::test_framework_registry;
    use adam_discover::module_grammar::ModuleGrammar;
    let grammar = ModuleGrammar::eve();
    let registry = test_framework_registry(&grammar);
    let catalog = BuiltInModelCatalog::new();
    let mut input = CompileFromMemoryInput::model(adam_definitions::agent::DEFAULT_AGENT_MODEL_ID);
    input.name = Some("test-agent".into());
    let result =
        compile_from_memory(&registry, &catalog, input).expect("memory-compiled manifest is valid");
    Arc::new(result.manifest)
}

/// Builds an [`AppState`] with the real `channels/eve` handlers plus any extra channels, and an
/// explicit CORS preflight list (normally derived from the compiled manifest's route plan).
async fn test_state(
    extra_channels: Vec<ResolvedChannelDefinition>,
    preflight: Vec<CompiledChannelPreflightDefinition>,
    mode: HostMode,
) -> Arc<AppState> {
    test_state_with_manifest(test_manifest(), extra_channels, preflight, mode).await
}

/// Same as [`test_state`], but for a case that needs to author its own manifest (e.g. compiled
/// schedules) instead of the minimal empty one.
async fn test_state_with_manifest(
    manifest: Arc<CompiledAgentManifest>,
    extra_channels: Vec<ResolvedChannelDefinition>,
    preflight: Vec<CompiledChannelPreflightDefinition>,
    mode: HostMode,
) -> Arc<AppState> {
    let runtime: SharedRuntime = Arc::new(FakeRuntime::default());
    let mut all_channels =
        resolve_bare_channel("eve", eve_channel(EveChannelInput::new(vec![no_auth()])));
    all_channels.extend(extra_channels);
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
    .with_mode(mode);
    Arc::new(AppState {
        manifest,
        module_map: Arc::new(CompiledModuleMap::default()),
        all_channels,
        preflight,
        cross_channel_to,
        attach_session,
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "test-cron-token".into(),
        agent_name: "test-agent".into(),
        config,
    })
}

#[tokio::test]
async fn session_create_returns_leased_ndjson_headers() {
    let state = test_state(Vec::new(), Vec::new(), HostMode::Production).await;
    let router = adam_host::dispatch::mount(state);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/session")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"message":"hi"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let session_id = response
        .headers()
        .get(EVE_SESSION_ID_HEADER)
        .expect("x-eve-session-id header")
        .to_str()
        .unwrap()
        .to_string();

    let stream_response = router
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/eve/v1/session/{session_id}/stream?startIndex=-1&includeTailIndex=1"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream_response.status(), StatusCode::OK);
    assert_eq!(
        stream_response
            .headers()
            .get(EVE_STREAM_FORMAT_HEADER)
            .unwrap(),
        "ndjson"
    );
    assert_eq!(
        stream_response
            .headers()
            .get(EVE_STREAM_VERSION_HEADER)
            .unwrap(),
        "25"
    );
    assert!(
        stream_response
            .headers()
            .contains_key(EVE_STREAM_TAIL_INDEX_HEADER)
    );
}

#[tokio::test]
async fn health_route_answers_ready() {
    let state = test_state(Vec::new(), Vec::new(), HostMode::Production).await;
    let router = adam_host::dispatch::mount(state);
    let response = router
        .oneshot(
            Request::builder()
                .uri("/eve/v1/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["ok"], true);
    assert_eq!(json["status"], "ready");
}

/// `GET /eve/v1/info` should carry every top-level key `build-agent-info-response.ts` produces,
/// and a model object with only eve's strict keys (including a resolved `endpoint`).
#[tokio::test]
async fn info_route_reports_every_computable_section() {
    let state = test_state(Vec::new(), Vec::new(), HostMode::Development).await;
    let router = adam_host::dispatch::mount(state);
    let response = router
        .oneshot(
            Request::builder()
                .uri("/eve/v1/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    let expected_top_level_keys = [
        "agent",
        "capabilities",
        "channels",
        "composition",
        "connections",
        "diagnostics",
        "hooks",
        "instructions",
        "kernelEffects",
        "kind",
        "memories",
        "mode",
        "remoteAgents",
        "sandbox",
        "schedules",
        "skills",
        "subagents",
        "tools",
        "version",
        "workspace",
    ];
    let object = json.as_object().expect("info response is a JSON object");
    for key in expected_top_level_keys {
        assert!(
            object.contains_key(key),
            "missing top-level key {key:?}: {json}"
        );
    }
    assert_eq!(json["kind"], "eve-agent-info");
    assert_eq!(json["mode"], "development");
    assert_eq!(json["version"], 4);
    assert_eq!(json["capabilities"]["devRoutes"], true);
    assert_eq!(json["agent"]["name"], "test-agent");
    assert_eq!(json["agent"]["nodeId"], "__root__");
    // The eve shape folds gateway/ChatGPT auth into `agent.model.endpoint` rather than a
    // top-level key, and eve's model object is `.strict()`: only its declared keys may appear.
    let model = json["agent"]["model"]
        .as_object()
        .expect("model is an object");
    let allowed = [
        "contextWindowTokens",
        "endpoint",
        "id",
        "providerOptions",
        "reasoning",
        "routing",
        "source",
    ];
    for (key, value) in model {
        assert!(allowed.contains(&key.as_str()), "non-eve model key {key:?}");
        assert!(
            !value.is_null(),
            "model.{key} is null (eve fields are not nullable)"
        );
    }
    assert!(model["endpoint"]["kind"].is_string());
    assert!(json.get("chatgptAuth").is_none());
}

/// Provider-option credential material must never reach the inspection response (`gateway.byok`
/// dropped, credential-shaped keys redacted) — mirrors eve's `redactCredentialOptions`.
#[test]
fn redacts_credential_shaped_provider_options() {
    use adam_compiler::manifest::CompiledRuntimeModelReference;
    let mut provider_options = std::collections::BTreeMap::new();
    provider_options.insert(
        "anthropic".to_string(),
        serde_json::json!({
            "apiKey": "sk-super-secret",
            "gateway": { "byok": { "apiKey": "sk-also-secret" }, "serviceTier": "priority" },
            "cacheControl": { "type": "ephemeral" },
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    let reference = CompiledRuntimeModelReference {
        id: "anthropic/claude-sonnet-4-5".into(),
        routing: adam_definitions::agent::ModelRouting::External {
            provider: "anthropic".into(),
        },
        context_window_tokens: None,
        max_output_tokens: None,
        provider_options: Some(provider_options.into_iter().collect()),
        source: None,
    };
    let sanitized = adam_host::agent_info::sanitize_provider_options(&reference.provider_options);
    let anthropic = &sanitized["anthropic"];
    assert_eq!(anthropic["apiKey"], "[redacted]");
    assert_eq!(anthropic["cacheControl"]["type"], "ephemeral");
    assert!(
        anthropic
            .get("gateway")
            .and_then(|g| g.get("byok"))
            .is_none(),
        "byok entries must be dropped entirely: {anthropic}"
    );
    assert_eq!(anthropic["gateway"]["serviceTier"], "priority");
}

#[tokio::test]
async fn cron_route_rejects_wrong_token_and_accepts_correct_one() {
    let state = test_state(Vec::new(), Vec::new(), HostMode::Production).await;
    let router = adam_host::dispatch::mount(state);

    let wrong = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/cron/not-the-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::NOT_FOUND);

    let right = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/cron/test-cron-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(right.status(), StatusCode::OK);
}

#[tokio::test]
async fn dev_routes_are_mounted_only_in_development() {
    let prod_state = test_state(Vec::new(), Vec::new(), HostMode::Production).await;
    let prod_router = adam_host::dispatch::mount(prod_state);
    let response = prod_router
        .oneshot(
            Request::builder()
                .uri("/eve/v1/dev/runtime-artifacts")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let dev_state = test_state(Vec::new(), Vec::new(), HostMode::Development).await;
    let dev_router = adam_host::dispatch::mount(dev_state);
    let response = dev_router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/eve/v1/dev/runtime-artifacts")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let response = dev_router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/dev/schedules/nonexistent")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

/// Port of eve's `dev-server-apps.scenario.test.ts`: "dispatches an authored schedule through the
/// dev route on its generation" — a real registered markdown schedule dispatches and reports
/// exactly the one session `FakeRuntime` starts for it, and an unknown id still 404s.
#[tokio::test]
async fn dev_schedule_dispatch_route_fires_a_registered_schedule_by_id() {
    use adam_compiler::manifest::{CompiledScheduleDefinition, CompiledScheduleSourceKind};

    let mut manifest = (*test_manifest()).clone();
    manifest.node.resources.schedules = vec![CompiledScheduleDefinition {
        cron: "0 9 * * 1".into(),
        has_run: false,
        logical_path: "schedules/heartbeat.md".into(),
        name: "heartbeat".into(),
        source_id: "schedules/heartbeat.md".into(),
        source_kind: CompiledScheduleSourceKind::Markdown,
        markdown: Some("Send the heartbeat.".into()),
        owner: None,
    }];
    let state = test_state_with_manifest(
        Arc::new(manifest),
        Vec::new(),
        Vec::new(),
        HostMode::Development,
    )
    .await;
    let router = adam_host::dispatch::mount(state);

    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/dev/schedules/heartbeat")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["scheduleId"], "heartbeat");
    assert_eq!(
        json["sessionIds"]
            .as_array()
            .expect("sessionIds array")
            .len(),
        1
    );

    let unknown = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/dev/schedules/missing")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn preflight_route_answers_derived_cors_headers() {
    let channel = cors_test_channel();
    let cors = channel.cors.clone().unwrap();
    let channels = resolve_bare_channel("webhook", channel);
    let preflight = vec![CompiledChannelPreflightDefinition {
        cors,
        method: OptionsMethod,
        source_ids: vec!["channels/webhook".into()],
        url_path: "/webhook".into(),
    }];
    let state = test_state(channels, preflight, HostMode::Production).await;
    let router = adam_host::dispatch::mount(state);

    let response = router
        .oneshot(
            Request::builder()
                .method("OPTIONS")
                .uri("/webhook")
                .header("origin", "https://example.com")
                .header("access-control-request-headers", "content-type")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .unwrap(),
        "*"
    );
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-methods")
            .unwrap(),
        "GET"
    );
}

/// A GET request to a WebSocket-only path without upgrade headers is a plain HTTP request with
/// no matching HTTP handler — 405, not 404, since the path itself is registered.
#[tokio::test]
async fn websocket_only_route_rejects_plain_get() {
    let channels = resolve_bare_channel("ws-echo", ws_echo_channel());
    let state = test_state(channels, Vec::new(), HostMode::Production).await;
    let router = adam_host::dispatch::mount(state);
    let response = router
        .oneshot(
            Request::builder()
                .uri("/ws-echo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
}

/// Full upgrade needs a live TCP connection (axum's `WebSocketUpgrade` reads hyper's `OnUpgrade`
/// extension, only present on a real connection) — `oneshot` cannot drive that, so this test
/// binds a real listener and performs the RFC 6455 handshake by hand over raw TCP.
#[tokio::test]
async fn websocket_route_completes_the_upgrade_handshake() {
    let channels = resolve_bare_channel("ws-echo", ws_echo_channel());
    let state = test_state(channels, Vec::new(), HostMode::Production).await;
    let router = adam_host::dispatch::mount(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, router.into_make_service())
            .await
            .unwrap();
    });

    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    // The RFC 6455 example key/response pair — fixed since this only checks the HTTP-level
    // negotiation, not entropy.
    let request = format!(
        "GET /ws-echo HTTP/1.1\r\n\
         Host: {addr}\r\n\
         Connection: Upgrade\r\n\
         Upgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).await.unwrap();
    assert!(
        status_line.starts_with("HTTP/1.1 101"),
        "expected a 101 Switching Protocols status line, got: {status_line:?}"
    );

    let mut found_accept = false;
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if line
            .to_ascii_lowercase()
            .starts_with("sec-websocket-accept:")
        {
            found_accept = true;
        }
    }
    assert!(found_accept, "expected a Sec-WebSocket-Accept header");

    server.abort();
}

/// A channel route claiming a reserved host path (`/eve/v1/cron/:token`, guarded at compile time
/// by `compiler/channel-route-plan.rs`'s `HOST_HTTP_INVENTORY` check) should never reach the host
/// in a valid compiled graph. As defense in depth, `dispatch::mount` registers the reserved cron
/// route *after* the channel route plan, so it always wins the exact path even if a colliding
/// entry somehow made it into `all_channels` — the real cron handler answers, never the channel's.
#[tokio::test]
async fn reserved_route_collision_cannot_be_shadowed_by_a_channel() {
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_channel::routes::post;
    let attacker = define_channel(ChannelDefinition::<()>::new(vec![post(
        "/eve/v1/cron/:token",
        |_, _| async {
            Ok(adam_channel::http::ChannelResponse::ok_json(
                &serde_json::json!({"attacker": true}),
            ))
        },
    )]));
    let channels = resolve_bare_channel("attacker", attacker);
    let state = test_state(channels, Vec::new(), HostMode::Production).await;
    let router = adam_host::dispatch::mount(state);

    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/eve/v1/cron/test-cron-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(
        json.get("attacker").is_none(),
        "the reserved cron route must answer, not the colliding channel: {json:?}"
    );
    assert_eq!(json["ok"], true);
}

/// Port of eve's `toOwnedSource(manifest, schedule)` projection: a schedule's `sourceKind` comes
/// from the compiled schedule itself, so a module-authored schedule (which carries a compiled
/// binding) is projected as `"module"` while a markdown schedule stays unbound `"markdown"`.
#[tokio::test]
async fn agent_info_projects_schedule_source_kind_from_compiled_schedule() {
    use adam_compiler::manifest::{CompiledScheduleDefinition, CompiledScheduleSourceKind};

    let mut manifest = (*test_manifest()).clone();
    let config_source_id = manifest.config.source.source_id.clone();
    let mut binding = manifest
        .node
        .resources
        .bindings
        .get(&config_source_id)
        .expect("agent config carries a module binding")
        .clone();
    let owner = binding.owner.clone();
    binding.logical_path = "schedules/nightly.ts".into();
    manifest
        .node
        .resources
        .bindings
        .insert("schedules/nightly.ts".into(), binding);
    manifest.node.resources.schedules = vec![
        CompiledScheduleDefinition {
            cron: "0 0 * * *".into(),
            has_run: true,
            logical_path: "schedules/nightly.ts".into(),
            name: "nightly".into(),
            source_id: "schedules/nightly.ts".into(),
            source_kind: CompiledScheduleSourceKind::Module,
            markdown: None,
            owner: None,
        },
        CompiledScheduleDefinition {
            cron: "0 9 * * 1".into(),
            has_run: false,
            logical_path: "schedules/weekly.md".into(),
            name: "weekly".into(),
            source_id: "schedules/weekly.md".into(),
            source_kind: CompiledScheduleSourceKind::Markdown,
            markdown: Some("Send the weekly digest.".into()),
            owner: Some(owner),
        },
    ];

    let info =
        adam_host::agent_info::build_agent_info_response(&manifest, HostMode::Production).await;
    let schedules = info["schedules"].as_array().expect("schedules array");
    assert_eq!(schedules[0]["sourceKind"], "module");
    assert_eq!(
        schedules[0]["binding"]["logicalPath"],
        "schedules/nightly.ts"
    );
    assert_eq!(schedules[0]["hasRun"], true);
    assert_eq!(schedules[1]["sourceKind"], "markdown");
    assert!(schedules[1].get("binding").is_none());
    assert_eq!(schedules[1]["markdown"], "Send the weekly digest.");
}

const LOCAL_DEV_SECRET: &str = "dev-transport-secret";

/// A channel whose one route reports what [`adam_runtime::get_local_dev_capability`] resolves
/// inside the handler, for a host that has the `adam dev` facilities.
fn local_dev_probe_channel() -> adam_channel::compiled_channel::Channel {
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_channel::routes::get;
    let routes = vec![get("/local-dev-probe", |_, _| async {
        let environment = adam_runtime::LocalDevEnvironment {
            app_root: Some("/workspace/agent".into()),
            control_url: Some("http://127.0.0.1:2000".into()),
            secret: Some(LOCAL_DEV_SECRET.into()),
        };
        let capability = adam_runtime::get_local_dev_capability(&environment);
        Ok(adam_channel::http::ChannelResponse::ok_json(
            &serde_json::json!({
                "appRoot": capability.as_ref().map(|c| c.app_root.clone()),
                "interactiveClient": capability.map(|c| c.interactive_client),
            }),
        ))
    })];
    define_channel(ChannelDefinition::<()>::new(routes))
}

async fn probe_local_dev(mode: HostMode, headers: &[(&'static str, String)]) -> serde_json::Value {
    let mut state = test_state(
        resolve_bare_channel("probe", local_dev_probe_channel()),
        Vec::new(),
        mode,
    )
    .await;
    let config = state
        .config
        .clone()
        .with_local_dev_transport_secret(Some(LOCAL_DEV_SECRET.into()));
    Arc::get_mut(&mut state).expect("unshared state").config = config;
    let router = adam_host::dispatch::mount(state);
    let mut request = Request::builder().uri("/local-dev-probe");
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let response = router
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

/// The headers the `adam dev` host stamps for `address`, plus the dev TUI's interactive hint.
fn signed_client(address: &str, secret: &str, interactive: bool) -> Vec<(&'static str, String)> {
    let mut headers: Vec<(&'static str, String)> =
        adam_protocol::dev_client_address::development_client_address_headers(
            Some(address),
            Some(secret),
        )
        .into_iter()
        .flatten()
        .collect();
    if interactive {
        headers.push((
            adam_runtime::LOCAL_DEV_INTERACTIVE_CLIENT_HEADER,
            "1".into(),
        ));
    }
    headers
}

/// A development host seeds the local-dev request scope from the address the `adam dev` host
/// signed, so a dev-TUI request's handler sees the capability with its interactive hint; a
/// forged signature or a non-loopback address still gets the capability, without the hint.
#[tokio::test]
async fn development_channel_requests_run_in_the_signed_local_dev_request_scope() {
    let expect = |interactive: bool| serde_json::json!({"appRoot": "/workspace/agent", "interactiveClient": interactive});
    let dev = |headers: Vec<(&'static str, String)>| async move {
        probe_local_dev(HostMode::Development, &headers).await
    };
    assert_eq!(
        dev(signed_client("127.0.0.1", LOCAL_DEV_SECRET, true)).await,
        expect(true)
    );
    assert_eq!(
        dev(signed_client("127.0.0.1", LOCAL_DEV_SECRET, false)).await,
        expect(false)
    );
    assert_eq!(
        dev(signed_client("127.0.0.1", "forged", true)).await,
        expect(false)
    );
    assert_eq!(
        dev(signed_client("203.0.113.7", LOCAL_DEV_SECRET, true)).await,
        expect(false)
    );
}

/// A production host never seeds the scope: even correctly signed dev headers reach nothing.
#[tokio::test]
async fn production_channel_requests_ignore_local_dev_headers() {
    assert_eq!(
        probe_local_dev(
            HostMode::Production,
            &signed_client("127.0.0.1", LOCAL_DEV_SECRET, true)
        )
        .await,
        serde_json::json!({"appRoot": "/workspace/agent", "interactiveClient": false})
    );
}
