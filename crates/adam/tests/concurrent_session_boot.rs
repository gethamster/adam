//! Concurrent session boot against a cold compiled-bundle cache, through the real host path.
//! (It lives in the facade because only `adam` may depend on both `adam-host` and `adam-session`.)
//!
//! The host serves `POST /eve/v1/session` from the real `channels/eve` handlers over a real
//! [`SessionRuntime`] and a real workflow worker (what [`adam_host::serve::serve`] starts). The
//! compiled bundle is loaded lazily into a process-wide cache whose concurrent callers share one
//! in-flight load. A session workflow *body* that awaited that load while another caller held it
//! suspended on a non-durable future, which the workflow executor reports as a replay divergence
//! (`REPLAY_DIVERGENCE`, "Workflow body suspended without a pending durable operation"): the run
//! failed at boot, before recording a single event, and every later command addressed to it
//! answered `NoActiveSession`.
//!
//! eve's session body never loads the bundle (`execution/session/entry.ts` reads `eve.mode`,
//! `eve.capabilities`, ... straight off the serialized context; the bundle is loaded by the steps
//! that need it). This test holds the bundle load in flight while N session bodies boot, and
//! requires every one of them to run its first turn once the load settles.

// The test waits on a real worker running on its own tasks: bounded wall-clock waits are the
// only way to give the bodies time to boot while the load is held.
#![allow(clippy::disallowed_methods)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use adam_channel::cross_channel_receive::{create_cross_channel_to_fn, to_cross_channel_targets};
use adam_channel::resolved::ResolvedChannelDefinition;
use adam_channel::routes::RouteDefinition;
use adam_channel::runtime::{Runtime, SharedRuntime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::none as no_auth;
use adam_channel_eve::channel::eve_channel;
use adam_channel_eve::types::EveChannelInput;
use adam_compiler::manifest::{
    CompiledAgentCompactionDefinition, CompiledAgentDefinition, CompiledRuntimeModelReference,
    CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
};
use adam_compiler::module_map::{CompiledModuleMap, CompiledModuleNodeScope};
use adam_definitions::agent::{ModelInstance, ModelRouting};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_host::config::{HostConfig, HostMode};
use adam_host::state::AppState;
use adam_model::mock::MockModel;
use adam_model::resolve::ModelResolver;
use adam_protocol::{EVE_SESSION_ID_HEADER, GetEventStreamOptions, StreamEvent};
use adam_runtime::RuntimeCompiledArtifactsSource;
use adam_runtime::compiled_agent_cache::{
    clear_compiled_runtime_agent_bundle_cache, get_compiled_runtime_agent_bundle,
};
use adam_runtime::loaders::resolve_runtime_compiled_artifacts_versioned_cache_key;
use adam_runtime::runtime_session::{
    BundledCompiledArtifacts, get_active_runtime_session, install_bundled_compiled_artifacts,
};
use adam_session::node_step::install_default_model_resolver;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, MemoryStore, RunStatus, WorkflowRegistry};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures::StreamExt;
use tower::ServiceExt;

/// How many sessions boot concurrently.
const SESSIONS: usize = 6;

struct MockResolver(MockModel);

impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _reference: &adam_context::keys::RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

/// Installs a single-agent compiled bundle as this process's bundled snapshot, the way
/// `adam::serve::install_artifacts` does at boot.
fn install_bundle_snapshot() {
    let config = CompiledAgentDefinition {
        has_approval: false,
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: Some(false),
        description: None,
        experimental: None,
        name: "test-agent".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: Some(CompiledRuntimeModelReference {
            id: "anthropic/claude-test".into(),
            routing: ModelRouting::Gateway {
                target: "anthropic".into(),
                byok: None,
            },
            context_window_tokens: Some(200_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }),
        dynamic_model: None,
    };
    let binding = |logical_path: &str, runtime_entry: bool| {
        adam_compiler::source_graph::CompiledModuleBinding {
            backing: adam_compiler::source_graph::AgentSourceBacking::Programmatic {
                dependencies: None,
                module_id: logical_path.into(),
                parameters: None,
                registry_id: "tests".into(),
                revision: "1".into(),
                semantic_revision: None,
            },
            logical_path: logical_path.into(),
            owner: adam_compiler::source_graph::AgentSourceOwner::Application,
            usage: adam_compiler::source_graph::CompiledModuleUsage {
                compile: true,
                runtime_entry,
            },
        }
    };
    let mut bindings = indexmap::IndexMap::new();
    bindings.insert("agent".to_string(), binding("agent.rs", false));
    bindings.insert("sandbox".to_string(), binding("sandbox.rs", true));
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            sandbox: Some(adam_compiler::manifest::CompiledSandboxDefinition {
                backend_name: None,
                description: None,
                inherits_parent: None,
                export_name: None,
                logical_path: "sandbox.rs".into(),
                revalidation_key: None,
                source_hash: "test".into(),
                source_id: "sandbox".into(),
                source_kind: Default::default(),
            }),
            ..Default::default()
        },
        config,
        Vec::new(),
    )
    .expect("manifest");
    let mut modules = indexmap::IndexMap::new();
    modules.insert(
        "sandbox".to_string(),
        adam_compiler::namespace::ModuleNamespace::default_export(
            adam_definitions::Export::Sandbox(Arc::new(
                adam_definitions::sandbox::SandboxDefinition::Own(
                    adam_definitions::sandbox::OwnSandboxDefinition {
                        backend: None,
                        description: None,
                        on_session: None,
                        bootstrap: None,
                        revalidation_key: None,
                    },
                ),
            )),
        ),
    );
    let mut nodes = indexmap::IndexMap::new();
    nodes.insert(
        adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        CompiledModuleNodeScope { modules },
    );
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(CompiledModuleMap { nodes }),
    });
}

/// The real `channels/eve` routes, resolved the way `adam-runtime` resolves a channel export.
fn eve_routes() -> Vec<ResolvedChannelDefinition> {
    let channel = eve_channel(EveChannelInput::new(vec![no_auth()]));
    channel
        .routes
        .iter()
        .filter_map(|route| match route {
            RouteDefinition::Http(http) => Some(ResolvedChannelDefinition {
                name: "eve".to_string(),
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

async fn recorded_events(runtime: &Arc<SessionRuntime>, session_id: &str) -> Vec<StreamEvent> {
    let tail = runtime
        .get_stream_tail_index(session_id)
        .await
        .expect("tail index");
    if tail < 0 {
        return Vec::new();
    }
    let mut stream = runtime
        .get_event_stream(session_id, GetEventStreamOptions::default())
        .await
        .expect("stream");
    let mut events = Vec::new();
    while events.len() as i64 <= tail {
        match stream.next().await {
            Some(Ok(event)) => events.push(event),
            _ => break,
        }
    }
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_sessions_boot_while_the_compiled_bundle_is_still_loading() {
    install_bundle_snapshot();
    install_default_model_resolver(Arc::new(MockResolver(MockModel::respond(|_| {
        "Hello from the mock".to_string()
    }))));
    let registry = WorkflowRegistry::new();
    register_session_workflows(&registry);
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig {
            park_after: Duration::from_millis(50),
            poll_interval: Duration::from_millis(10),
            ..EngineConfig::for_deployment("build:test")
        },
    );
    let source = RuntimeCompiledArtifactsSource::bundled();
    let runtime = SessionRuntime::new(
        engine.clone(),
        SessionRuntimeConfig {
            compiled_artifacts_source: source.clone(),
            ..Default::default()
        },
    );

    // Boot: the host resolves the bundle before it serves anything.
    let bundle = get_compiled_runtime_agent_bundle(&source, None)
        .await
        .expect("the bundled agent resolves");
    let shared_runtime: SharedRuntime = runtime.clone();
    let all_channels = Arc::new(eve_routes());
    let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let clock: adam_workflow::SharedClock = Arc::new(adam_workflow::clock::SystemClock);
    let state = Arc::new(AppState {
        manifest: adam_runtime::loaders::load_compiled_manifest(
            &get_active_runtime_session(),
            &source,
        )
        .expect("manifest"),
        module_map: bundle.module_map.clone(),
        cross_channel_to: create_cross_channel_to_fn(
            shared_runtime.clone(),
            to_cross_channel_targets(&all_channels),
        ),
        attach_session: create_attach_session_fn(
            shared_runtime.clone(),
            SessionHandleMetadata::default(),
        ),
        all_channels,
        preflight: Vec::new(),
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "test-cron-token".into(),
        agent_name: "test-agent".into(),
        config: HostConfig::new(source.clone(), shared_runtime, bind_addr, clock)
            .with_engine(engine.clone())
            .with_mode(HostMode::Production),
    });
    let router = adam_host::dispatch::mount(state);

    // N concurrent `POST /eve/v1/session`s. The worker is not running yet, so every run is
    // pending when the cache goes cold below.
    let creates = (0..SESSIONS).map(|index| {
        let router = router.clone();
        async move {
            let response = router
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/eve/v1/session")
                        .header("content-type", "application/json")
                        .body(Body::from(format!(r#"{{"message":"hi {index}"}}"#)))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            response
                .headers()
                .get(EVE_SESSION_ID_HEADER)
                .expect("x-eve-session-id header")
                .to_str()
                .unwrap()
                .to_string()
        }
    });
    let session_ids = futures::future::join_all(creates).await;

    // The cache goes cold (a snapshot reinstall, a rebuilt disk artifact's new cache key), and one
    // caller starts reloading it: the load stays in flight until `release` fires.
    clear_compiled_runtime_agent_bundle_cache();
    let active = get_active_runtime_session();
    let slot = active.bundle_slot(
        &source.cache_key(),
        &resolve_runtime_compiled_artifacts_versioned_cache_key(&active, &source),
    );
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let (started, in_flight) = tokio::sync::oneshot::channel::<()>();
    let loader = tokio::spawn({
        let bundle = bundle.clone();
        async move {
            slot.get_or_init(|| async move {
                let _ = started.send(());
                let _ = released.await;
                bundle
            })
            .await;
        }
    });
    in_flight.await.expect("the bundle load is in flight");

    // Every session body boots while the load is still in flight.
    let worker = engine.spawn_worker();
    tokio::time::sleep(Duration::from_millis(500)).await;
    for session_id in &session_ids {
        let run = engine.get_run(session_id).get().await.expect("run");
        assert_ne!(
            run.status,
            RunStatus::Failed,
            "session {session_id} failed while the bundle was loading: {:?}",
            run.error
        );
    }
    let _ = release.send(());
    loader.await.expect("loader");

    // Once the load settles, every session runs its first turn and parks waiting.
    for session_id in &session_ids {
        let mut types = Vec::new();
        for _ in 0..200 {
            types = recorded_events(&runtime, session_id)
                .await
                .iter()
                .map(StreamEvent::event_type)
                .collect::<Vec<_>>();
            if types.contains(&"session.waiting") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            types.contains(&"turn.completed") && types.contains(&"session.waiting"),
            "session {session_id} recorded {types:?}"
        );
    }
    worker.shutdown().await;
}
