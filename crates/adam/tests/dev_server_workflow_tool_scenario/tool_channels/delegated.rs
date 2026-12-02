use super::*;
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_runtime::RuntimeCompiledArtifactsSource;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_workflow::{Engine, EngineConfig, SqliteStore, WorkflowRegistry};

fn delegated_model(observed: Arc<HandoffObserved>) -> MockModel {
    MockModel::respond(move |request| {
        let last = request.last_user_message.as_deref().unwrap_or_default();
        if let Some(control) = last.strip_prefix("delegate-owned ") {
            if request
                .tool_results
                .iter()
                .any(|result| result.name == "handoff_inline")
            {
                return MockModelResponse::from("ROOT_AFTER_CHILD_READY");
            }
            let (target, kind) = control.split_once(' ').unwrap();
            let (name, input) = if request
                .tool_results
                .iter()
                .any(|result| result.name == "delegate_owned")
            {
                ("handoff_inline", json!({}))
            } else {
                ("delegate_owned", json!({"target":target,"kind":kind}))
            };
            return MockModelResponse {
                tool_calls: vec![MockModelToolCall::new(name, input)],
                ..Default::default()
            };
        }
        handoff_response(request, &observed)
    })
}

async fn install_children(
    target: adam_channel::compiled_channel::Channel,
    observed: Arc<HandoffObserved>,
    peer_origin: String,
) -> adam_runtime::runtime_session::BundledCompiledArtifacts {
    use adam_compiler::loader::MapAuthoredModuleLoader;
    use adam_compiler::model_catalog::BuiltInModelCatalog;
    use adam_compiler::module_map::create_programmatic_compiled_module_map;
    use adam_compiler::namespace::ModuleNamespace;
    use adam_compiler::normalize_helpers::CompileEnvironment;
    use adam_definitions::subagent::{
        HeadersValue, RemoteAgentInput, RemoteAgentProtocol, RemoteAgentUrl, define_remote_agent,
    };
    use adam_definitions::{Export, agent::AgentDefinition};
    use adam_discover::discover_agent::{DiscoverRole, discover_agent_with};
    use adam_discover::testing::{MemoryAgentProjectInput, build_memory_agent_project};
    let delegate = workflow_tool(
        "native-handoff/delegate-owned",
        "Call an authored child.",
        json!({"type":"object","properties":{"target":{"type":"string"},"kind":{"type":"string"}},"required":["target","kind"],"additionalProperties":false}),
        false,
        Arc::new(|input, ctx| {
            Box::pin(async move {
                let reply = ctx
                    .agent(
                        input["target"].as_str().unwrap(),
                        adam_definitions::tool::AgentInput {
                            agent_id: None,
                            message: format!("child-owned {}", input["kind"].as_str().unwrap())
                                .into(),
                            output_schema: None,
                        },
                    )
                    .await?;
                Ok(ToolOutcome::Value(reply))
            })
        }),
    );
    let mut agent = AgentDefinition::new(adam_test_runtime::TEST_DEFAULT_MODEL_ID);
    agent.default_tools = Some(false);
    agent.description = Some("Actual authored native child".into());
    agent.experimental =
        Some(serde_json::from_value(json!({"workflow":{"retention":"default"}})).unwrap());
    let remote = define_remote_agent(RemoteAgentInput {
        description: "Actual callback-backed native peer".into(),
        remote_protocol: RemoteAgentProtocol::NativeUnversioned,
        forward_principal: Some(false),
        headers: Some(HeadersValue::Static(std::collections::BTreeMap::from([(
            "authorization".into(),
            "Bearer tool-channel-fixture".into(),
        )]))),
        url: Some(RemoteAgentUrl::Static(peer_origin)),
        ..Default::default()
    });
    let inline = handoff_tool(target.clone(), observed.clone());
    let workflow = handoff_workflow(target.clone(), observed.clone(), false);
    let background = handoff_workflow(target.clone(), observed, true);
    let exports: Vec<(&str, Export)> = vec![
        ("agent.ts", Export::Agent(Arc::new(agent.clone()))),
        ("channels/handoff.ts", Export::Channel(target)),
        ("subagents/local/agent.ts", Export::Agent(Arc::new(agent))),
        ("subagents/remote.ts", remote.into()),
        ("tools/delegate_owned.ts", delegate.into()),
        ("tools/handoff_inline.ts", inline.clone().into()),
        ("tools/handoff_workflow.ts", workflow.clone().into()),
        ("tools/handoff_background.ts", background.clone().into()),
        ("subagents/local/tools/handoff_inline.ts", inline.into()),
        ("subagents/local/tools/handoff_workflow.ts", workflow.into()),
        (
            "subagents/local/tools/handoff_background.ts",
            background.into(),
        ),
    ];
    let project = build_memory_agent_project(
        MemoryAgentProjectInput::default().agent_files(exports.iter().map(|(path, _)| (*path, ""))),
    );
    let mut loader = MapAuthoredModuleLoader::new();
    for (path, export) in exports {
        loader.insert(
            adam_discover::path::join2(&project.agent_root, path),
            ModuleNamespace::default_export(export),
        );
    }
    let framework = adam_tools::framework::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(format!("/fixture/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::new(
                            StatusCode::NOT_FOUND,
                        ))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let discovered = discover_agent_with(
        project.cx(),
        &project.agent_root,
        &project.app_root,
        DiscoverRole::Agent,
    )
    .unwrap();
    let catalog = BuiltInModelCatalog::new();
    let env = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &project.source,
        grammar: &project.grammar,
    };
    let mut diagnostics = vec![];
    let manifest =
        adam_compiler::compile_agent_manifest(&discovered.manifest, &env, &mut diagnostics)
            .unwrap();
    assert!(
        !diagnostics.iter().any(|diagnostic| diagnostic.severity
            == adam_discover::diagnostics::DiscoverDiagnosticSeverity::Error),
        "{diagnostics:?}"
    );
    let module_map =
        create_programmatic_compiled_module_map(&manifest, &[&framework], &loader).unwrap();
    let artifacts = adam_runtime::runtime_session::BundledCompiledArtifacts {
        manifest: Arc::new(manifest),
        metadata: None,
        module_map: Arc::new(module_map),
    };
    adam_runtime::runtime_session::install_bundled_compiled_artifacts(artifacts.clone());
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    let definitions = std::iter::once(&bundle.graph.root)
        .chain(bundle.graph.nodes_by_node_id.values())
        .flat_map(|node| node.tool_registry.tools_by_name.values())
        .filter_map(|registered| registered.definition.definition.as_ref());
    adam_session::register_workflow_tools(definitions);
    artifacts
}

fn authenticated_routes() -> Vec<ResolvedChannelDefinition> {
    let auth = adam_channel_auth::AuthFn::new(|request| async move {
        Ok(
            (request.header("authorization") == Some("Bearer tool-channel-fixture")).then(|| {
                serde_json::from_value(
                    json!({"attributes":{},"authenticator":"tool-channel-fixture",
                "principalId":"native-peer","principalType":"runtime"}),
                )
                .unwrap()
            }),
        )
    });
    let channel = eve_channel(EveChannelInput::new(vec![auth]));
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
            _ => None,
        })
        .collect()
}

async fn serve(
    listener: tokio::net::TcpListener,
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
    artifacts: &adam_runtime::runtime_session::BundledCompiledArtifacts,
) -> (
    tokio_util::sync::CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let shared_runtime: SharedRuntime = runtime;
    let all_channels = Arc::new(authenticated_routes());
    let address = listener.local_addr().unwrap();
    let config = HostConfig::new(
        RuntimeCompiledArtifactsSource::bundled(),
        shared_runtime.clone(),
        address,
        Arc::new(adam_workflow::SystemClock),
    )
    .with_engine(engine.clone())
    .with_public_url(format!("http://{address}"))
    .with_mode(HostMode::Development)
    .with_sweeper_interval(None)
    .with_framework_route_handlers(
        adam_channel_eve::framework_routes::FrameworkRouteHandlers {
            session_callback: Some(
                adam_subagents::callback_route::session_callback_route_handler(engine.clone()),
            ),
            task_input: Some(adam_subagents::task_input_route::task_input_route_handler(
                engine,
            )),
            ..Default::default()
        },
    );
    let state = Arc::new(AppState {
        manifest: artifacts.manifest.clone(),
        module_map: artifacts.module_map.clone(),
        cross_channel_to: create_cross_channel_to_fn(
            shared_runtime.clone(),
            to_cross_channel_targets(&all_channels),
        ),
        attach_session: create_attach_session_fn(shared_runtime, SessionHandleMetadata::default()),
        all_channels,
        preflight: vec![],
        wait_until_tracker: tokio_util::task::TaskTracker::new(),
        cron_token: "fixture-cron".into(),
        agent_name: "tool-channel-peer".into(),
        config,
    });
    let stop = tokio_util::sync::CancellationToken::new();
    let stopping = stop.clone();
    let task = tokio::spawn(async move {
        axum::serve(listener, adam_host::dispatch::mount(state))
            .with_graceful_shutdown(stopping.cancelled_owned())
            .await
            .unwrap();
    });
    (stop, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_declared_local_and_callback_backed_remote_children_cannot_send_as_root() {
    let directory = handoff_directory();
    let output = tokio::time::timeout(
        Duration::from_secs(90),
        tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tool_channels::delegated::owned_children_process",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env_clear()
            // The child runs the same unoptimised futures and needs the same thread stack.
            .envs(std::env::var_os("RUST_MIN_STACK").map(|value| ("RUST_MIN_STACK", value)))
            .env("ADAM_TOOL_CHANNEL_CHILD", "1")
            .env("ADAM_DEV", "1")
            .env("TMPDIR", directory.path())
            .envs(
                std::env::var_os("ADAM_TOOL_CHANNEL_DIAGNOSTIC_OUTPUT")
                    .map(|value| ("ADAM_TOOL_CHANNEL_DIAGNOSTIC_OUTPUT", value)),
            )
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    for line in String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter(|line| line.starts_with("native_tool_channel_"))
    {
        eprintln!("{line}");
    }
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated real two-engine native child proof"]
async fn owned_children_process() {
    assert_eq!(std::env::var("ADAM_TOOL_CHANNEL_CHILD").unwrap(), "1");
    let directory = handoff_directory();
    let parent_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let parent_origin = format!("http://{}", parent_listener.local_addr().unwrap());
    let peer_origin = format!("http://{}", peer_listener.local_addr().unwrap());
    let observed = Arc::new(HandoffObserved::default());
    let target = handoff_channel(observed.clone());
    let parent_store = Arc::new(
        SqliteStore::open(directory.path().join("parent.sqlite"))
            .await
            .unwrap(),
    );
    let app = handoff_app(target.clone(), observed.clone())
        .with_model(Arc::new(delegated_model(observed.clone())))
        .with_store({
            let store = parent_store.clone();
            move |_| store
        });
    let mut parent = TestRuntime::start(app).await;
    parent.artifacts = install_children(target.clone(), observed.clone(), peer_origin).await;
    adam_subagents::runtime::install_subagent_runtime(
        adam_subagents::child_runtime::SubagentTierConfig::new(
            parent.engine.clone(),
            RuntimeCompiledArtifactsSource::bundled(),
        )
        .with_callback_base_url(parent_origin),
    );
    let peer_store = Arc::new(
        SqliteStore::open(directory.path().join("peer.sqlite"))
            .await
            .unwrap(),
    );
    let registry = WorkflowRegistry::new();
    adam_session::register_session_workflows(&registry);
    let peer_engine = Engine::new(
        peer_store,
        registry,
        EngineConfig {
            poll_interval: Duration::from_millis(20),
            park_after: Duration::from_millis(200),
            ..EngineConfig::for_deployment("tool-channel-native-peer")
        },
    );
    let peer_runtime = SessionRuntime::new(peer_engine.clone(), SessionRuntimeConfig::default());
    let worker = peer_engine.spawn_worker();
    let parent_host = serve(
        parent_listener,
        parent.runtime.clone(),
        parent.engine.clone(),
        &parent.artifacts,
    )
    .await;
    let peer_host = serve(
        peer_listener,
        peer_runtime,
        peer_engine.clone(),
        &parent.artifacts,
    )
    .await;
    let router = native_router(&parent);
    for delegated in ["local", "remote"] {
        for kind in ["inline", "workflow", "background"] {
            let before = observed.refused.lock().unwrap().len();
            let sends_before = observed.receives.lock().unwrap().len();
            let sender_before = observed.senders.lock().unwrap().len();
            let source = parent
                .runtime
                .create_session(RunInput::new(
                    handoff_adapter().await,
                    Some(handoff_actor("alice")),
                    RunInputMessage {
                        message: Some(format!("delegate-owned {delegated} {kind}").into()),
                        ..Default::default()
                    },
                    adam_protocol::RunMode::Conversation,
                ))
                .await
                .unwrap()
                .session_id;
            read_turn_events(&router, &source).await;
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    if observed.refused.lock().unwrap().len() > before {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("actual child tool reaches the delegated authority refusal");
            assert!(
                observed.refused.lock().unwrap()[before..]
                    .iter()
                    .all(|error| error.contains("delegated"))
            );
            assert_eq!(
                observed.receives.lock().unwrap().len(),
                sends_before + 2,
                "only the new root call after consuming the child's result may enter the receiver"
            );
            let senders = observed.senders.lock().unwrap().clone();
            let child = senders[sender_before..]
                .iter()
                .find(|sender| sender["session"] != source)
                .unwrap();
            let child_id = child["session"].as_str().unwrap();
            assert!(
                observed
                    .refused_sessions
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|id| id == child_id),
                "refusal belongs to this actual child, including repeated attempts"
            );
            let (owner, other) = if delegated == "local" {
                (&parent.engine, &peer_engine)
            } else {
                (&peer_engine, &parent.engine)
            };
            assert!(
                owner.store().get_run(child_id).await.is_ok(),
                "actual native child owner exists"
            );
            assert!(
                other.store().get_run(child_id).await.is_err(),
                "separate store cannot impersonate the child owner"
            );
            let recipient = wait_handoff_recipient(&parent, &source).await;
            read_turn_events(&router, &recipient).await;
        }
    }
    parent_host.0.cancel();
    peer_host.0.cancel();
    parent_host.1.await.unwrap();
    peer_host.1.await.unwrap();
    worker.shutdown().await;
    parent.shutdown().await;
}
