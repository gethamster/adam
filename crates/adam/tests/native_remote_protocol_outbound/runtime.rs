use super::*;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::cross_channel_receive::create_cross_channel_to_fn;
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::route_context::{RouteInvocationRuns, TypeMap};
use adam_channel::routes::{RouteDefinition, RouteHandlerArgs};
use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_auth::AuthFn;
use adam_channel_eve::{EveChannelInput, eve_channel};
use adam_protocol::{RunMode, SessionCapabilities, UserContent};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_session::workflow_registry::register_session_workflows;
use adam_session::workflow_runtime::{SessionRuntime, SessionRuntimeConfig};
use adam_subagents::child_runtime::SubagentTierConfig;
use adam_subagents::runtime::install_subagent_runtime;
use adam_workflow::{Engine, EngineConfig, SqliteStore, WorkerHandle, WorkflowRegistry};
use futures::StreamExt;
use std::collections::BTreeMap;
use std::path::Path;

pub(super) struct Fixture {
    pub runtime: Arc<SessionRuntime>,
    pub engine: Arc<Engine>,
    store: Arc<SqliteStore>,
    worker: Option<WorkerHandle>,
}

impl Fixture {
    pub async fn open(root: &Path) -> Self {
        let store = Arc::new(
            SqliteStore::open(root.join("session.sqlite"))
                .await
                .unwrap(),
        );
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::new(
            store.clone(),
            registry,
            EngineConfig {
                park_after: Duration::from_millis(20),
                poll_interval: Duration::from_millis(10),
                ..EngineConfig::for_deployment("native-remote-protocol-outbound")
            },
        );
        let source = RuntimeCompiledArtifactsSource::bundled();
        install_subagent_runtime(
            SubagentTierConfig::new(engine.clone(), source.clone())
                .with_callback_base_url("https://parent.fixture/eve/support"),
        );
        adam_session::install_default_prepared_tool_lowering(
            adam_subagents::dynamic_tools::prepared_tool_lowering_fn(),
        );
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                compiled_artifacts_source: source,
                ..Default::default()
            },
        );
        let worker = engine.spawn_worker();
        Self {
            runtime,
            engine,
            store,
            worker: Some(worker),
        }
    }

    pub async fn create(&self, name: &str) -> String {
        let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &RuntimeCompiledArtifactsSource::bundled(),
            None,
        )
        .await
        .unwrap();
        let adapter = bundle
            .node
            .channels
            .iter()
            .find(|channel| channel.name == "opening")
            .unwrap()
            .adapter
            .clone()
            .unwrap();
        let handle = self
            .runtime
            .create_session(RunInput {
                continuation_token: Some(format!("fixture:{name}")),
                audience_auth: Some(Some(authored::actor("opening"))),
                capabilities: Some(SessionCapabilities {
                    request_input: Some(true),
                }),
                ..RunInput::new(
                    adapter,
                    Some(authored::actor("opening")),
                    RunInputMessage {
                        message: Some(UserContent::text(format!("open-{name}"))),
                        ..Default::default()
                    },
                    RunMode::Conversation,
                )
            })
            .await
            .unwrap();
        handle.session_id.clone()
    }

    fn args(&self, params: BTreeMap<String, String>) -> RouteHandlerArgs {
        let runtime: Arc<dyn Runtime> = self.runtime.clone();
        let channel = eve_channel(EveChannelInput::new(Vec::new()));
        let operations = create_channel_operations(ChannelAddressInput {
            task_delivery_policy: None,
            adapter: channel.adapter.clone(),
            channel_name: "eve".into(),
            metadata: None,
            runtime: runtime.clone(),
            turn_policy: None,
        });
        let mut extensions = TypeMap::default();
        extensions.insert(RouteInvocationRuns(Arc::new(
            adam_host::invocation_runs::EngineInvocationRuns::new(self.engine.clone()),
        )));
        extensions.insert(
            adam_subagents::stream_proxy::remote_agent_stream_headers_resolver(
                RuntimeCompiledArtifactsSource::bundled(),
                self.engine.clone(),
            ),
        );
        RouteHandlerArgs {
            from: operations.from,
            resolve_session: operations.resolve_session,
            attach_session: create_attach_session_fn(
                runtime.clone(),
                SessionHandleMetadata {
                    channel_kind: Some("eve".into()),
                    channel_name: Some("eve".into()),
                    accepted_deployment_id: Some("remote-protocol-fixture".into()),
                    ..Default::default()
                },
            ),
            to: create_cross_channel_to_fn(runtime, Vec::new()),
            params,
            wait_until: Arc::new(|task| {
                tokio::spawn(task);
            }),
            request_ip: None,
            extensions,
        }
    }

    async fn route(
        &self,
        pattern: &str,
        request: ChannelRequest,
        params: BTreeMap<String, String>,
    ) -> ChannelResponse {
        let auth = AuthFn::new(|request| async move {
            Ok(match request.header("authorization") {
                Some("Bearer owner") => Some(authored::actor("answer-owner")),
                Some("Bearer stranger") => Some(authored::actor("stranger")),
                _ => None,
            })
        });
        let channel = eve_channel(EveChannelInput::new(vec![auth]).enforce_session_ownership(true));
        let handler = channel
            .routes
            .iter()
            .find_map(|route| match route {
                RouteDefinition::Http(route)
                    if route.path == pattern
                        && match route.method {
                            adam_definitions::channel::ChannelMethod::Post => {
                                request.method == http::Method::POST
                            }
                            adam_definitions::channel::ChannelMethod::Get => {
                                request.method == http::Method::GET
                            }
                            _ => false,
                        } =>
                {
                    Some(route.handler.clone())
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("missing native Eve route {pattern}"));
        handler(request, self.args(params)).await.unwrap()
    }

    pub async fn send(&self, parent: &str, body: Value, auth: Option<&str>) -> ChannelResponse {
        let request = ChannelRequest::new(
            http::Method::POST,
            format!("https://parent.fixture/eve/support/eve/v1/session/{parent}")
                .parse()
                .unwrap(),
        )
        .with_json_body(&body);
        let request = match auth {
            Some(auth) => request.with_header("authorization", auth),
            None => request,
        };
        self.route(
            adam_protocol::routes::EVE_SESSION_ROUTE_PATTERN,
            request,
            BTreeMap::from([("sessionId".into(), parent.into())]),
        )
        .await
    }

    pub async fn cancel(&self, parent: &str, turn: &str) -> ChannelResponse {
        self.route(
            adam_protocol::routes::EVE_SESSION_CANCEL_ROUTE_PATTERN,
            ChannelRequest::new(
                http::Method::POST,
                format!("https://parent.fixture/eve/v1/session/{parent}/cancel")
                    .parse()
                    .unwrap(),
            )
            .with_header("authorization", "Bearer owner")
            .with_json_body(&json!({"turnId":turn})),
            BTreeMap::from([("sessionId".into(), parent.into())]),
        )
        .await
    }

    pub async fn pause_worker(&mut self) {
        if let Some(worker) = self.worker.take() {
            tokio::time::timeout(Duration::from_secs(15), worker.shutdown())
                .await
                .expect("native worker releases its actual durable boundary");
        }
    }

    pub fn resume_worker(&mut self) {
        assert!(
            self.worker.is_none(),
            "only one fixture worker owns the engine"
        );
        self.worker = Some(self.engine.spawn_worker());
    }

    pub async fn drain(&self, parent: &str) {
        assert!(
            self.worker.is_none(),
            "inline native drive requires the worker to have released ownership"
        );
        let outcome = tokio::time::timeout(Duration::from_secs(15), self.engine.drive(parent))
            .await
            .expect("bounded actual inbox drain")
            .unwrap();
        assert!(
            matches!(
                outcome,
                adam_workflow::ExecutionOutcome::Parked { wake_at: None }
            ),
            "native parent must finish draining at an actual external wait: {outcome:?}"
        );
    }

    pub async fn callback(&self, create: &Value, body: Value) -> ChannelResponse {
        let callback = &create["body"]["callback"];
        let handler =
            adam_subagents::callback_route::session_callback_route_handler(self.engine.clone());
        handler(
            ChannelRequest::new(
                http::Method::POST,
                callback["url"].as_str().unwrap().parse().unwrap(),
            )
            .with_json_body(&body),
            self.args(BTreeMap::from([(
                "token".into(),
                callback["token"].as_str().unwrap().into(),
            )])),
        )
        .await
        .unwrap()
    }

    pub async fn proxy(
        &self,
        parent: &str,
        call: &str,
        child: &str,
        auth: Option<&str>,
    ) -> ChannelResponse {
        let path =
            adam_protocol::routes::create_eve_subagent_stream_route_path(parent, call, child);
        let request = ChannelRequest::new(
            http::Method::GET,
            format!("https://parent.fixture{path}").parse().unwrap(),
        );
        let request = match auth {
            Some(auth) => request.with_header("authorization", auth),
            None => request,
        };
        self.route(
            adam_protocol::routes::EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
            request,
            BTreeMap::from([
                ("parentSessionId".into(), parent.into()),
                ("callId".into(), call.into()),
                ("childSessionId".into(), child.into()),
            ]),
        )
        .await
    }

    pub async fn native_stream(&self, parent: &str) -> ChannelResponse {
        self.route(
            adam_protocol::routes::EVE_SESSION_STREAM_ROUTE_PATTERN,
            ChannelRequest::new(
                http::Method::GET,
                format!("https://parent.fixture/eve/v1/session/{parent}/stream?follow=false")
                    .parse()
                    .unwrap(),
            )
            .with_header("authorization", "Bearer owner"),
            BTreeMap::from([("sessionId".into(), parent.into())]),
        )
        .await
    }

    pub async fn events(&self, id: &str) -> Vec<Value> {
        let mut stream = self
            .runtime
            .get_event_snapshot(id, Default::default())
            .await
            .unwrap();
        let mut events = Vec::new();
        while let Some(event) = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
        {
            events.push(serde_json::to_value(event.unwrap()).unwrap());
        }
        events
    }

    pub async fn bindings(&self, id: &str) -> Vec<Value> {
        let writer = self
            .engine
            .writable(id, Some("eve.internal.remoteChildBindings.v1"));
        let page = writer.read_chunks(0, 256).await.unwrap();
        page.chunks
            .iter()
            .map(|bytes| serde_json::from_slice(bytes).unwrap())
            .collect()
    }

    pub async fn wait_event(&self, id: &str, kind: &str, after: usize) -> Value {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let events = self.events(id).await;
                if let Some(event) = events
                    .iter()
                    .skip(after)
                    .find(|event| event["type"] == kind)
                {
                    return event.clone();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing {kind} in {id}"))
    }

    pub async fn checkpoint(&self, id: &str) {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let steps = self.engine.store().list_steps(id).await.unwrap();
                if steps.iter().any(|s| {
                    s.step_name == "turnStep" && s.status == adam_workflow::StepStatus::Completed
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("native parent turn checkpoint commits");
    }

    pub async fn wait_task_output(&self, parent: &str, call: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                for step in self.engine.store().list_steps(parent).await.unwrap() {
                    if step.status != adam_workflow::StepStatus::Completed {
                        continue;
                    }
                    let Some(output) = step.output else {
                        continue;
                    };
                    let transition = output.get("ok").unwrap_or(&output);
                    let Some(state) = transition
                        .get("sessionState")
                        .filter(|state| !state.is_null())
                    else {
                        continue;
                    };
                    let state: adam_session::durable_session_store::DurableSessionState =
                        serde_json::from_value(state.clone()).unwrap();
                    for task in adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(
                        state.session_state(),
                    )
                    .unwrap()
                    {
                        if task.call_id == call
                            && let Some(result) = task
                                .task
                                .outcome
                                .as_ref()
                                .and_then(|outcome| outcome.pointer("/lastOutput/data"))
                        {
                            return result.clone();
                        }
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the exact native task result must be consumed into its parent checkpoint")
    }

    pub async fn routed_count(&self, id: &str) -> usize {
        self.engine
            .store()
            .list_steps(id)
            .await
            .unwrap()
            .iter()
            .filter(|s| {
                s.step_name == "routeProxiedDeliver"
                    && s.status == adam_workflow::StepStatus::Completed
            })
            .count()
    }

    pub async fn wait_routed(&self, id: &str, before: usize) {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if self.routed_count(id).await > before {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the actual answer transport result must commit before its assertion");
    }

    pub async fn close(self) {
        if let Some(worker) = self.worker {
            worker.shutdown().await;
        }
        drop(self.runtime);
        drop(self.engine);
        self.store.pool().close().await;
    }
}
