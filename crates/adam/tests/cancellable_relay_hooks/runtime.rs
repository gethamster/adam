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
use adam_session::workflow_runtime::SessionRuntime;
use adam_workflow::Engine;
use futures::StreamExt;
use std::collections::BTreeMap;

struct Model(adam_model::SharedModel);
impl adam_model::resolve::ModelResolver for Model {
    fn resolve(
        &self,
        _: &adam_context::keys::RuntimeModelReference,
        _: Option<&adam_definitions::agent::ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model) })
    }
}

/// One actual native bundle/worker installation for this binary's sole outer test.
pub(super) struct Owner {
    pub runtime: Arc<SessionRuntime>,
    pub engine: Arc<Engine>,
    worker: Option<adam_workflow::WorkerHandle>,
}
impl Owner {
    pub async fn start(app: adam_test_runtime::TestApp) -> Self {
        let artifacts = authored::compile(&app);
        Self::start_inner(app, artifacts, true).await
    }
    pub async fn open_legacy(
        app: adam_test_runtime::TestApp,
        artifacts: adam_runtime::runtime_session::BundledCompiledArtifacts,
    ) -> Self {
        Self::start_inner(app, artifacts, false).await
    }
    async fn start_inner(
        mut app: adam_test_runtime::TestApp,
        artifacts: adam_runtime::runtime_session::BundledCompiledArtifacts,
        worker: bool,
    ) -> Self {
        adam_runtime::runtime_session::install_bundled_compiled_artifacts(artifacts);
        adam_session::install_default_model_resolver(Arc::new(Model(
            app.model_override.take().unwrap(),
        )));
        adam_session::workflow_callback_url::install_deployment_origin(
            adam_test_runtime::TEST_DEPLOYMENT_ORIGIN,
        );
        let mut store: adam_workflow::store::SharedStore =
            Arc::new(adam_workflow::SqliteStore::in_memory().await.unwrap());
        if let Some(wrap) = app.store_wrapper.take() {
            store = wrap(store);
        }
        let registry = adam_workflow::WorkflowRegistry::new();
        adam_session::register_session_workflows(&registry);
        adam_session::register_framework_workflow_tools();
        let engine = Engine::new(
            store,
            registry,
            adam_workflow::EngineConfig {
                poll_interval: Duration::from_millis(20),
                park_after: Duration::from_millis(200),
                step_retry_delay: Duration::from_millis(20),
                ..adam_workflow::EngineConfig::for_deployment(adam_test_runtime::TEST_DEPLOYMENT_ID)
            },
        );
        let source = RuntimeCompiledArtifactsSource::bundled();
        let runtime = SessionRuntime::new(
            engine.clone(),
            adam_session::workflow_runtime::SessionRuntimeConfig {
                compiled_artifacts_source: source.clone(),
                ..Default::default()
            },
        );
        adam_subagents::runtime::install_subagent_runtime(
            adam_subagents::child_runtime::SubagentTierConfig::new(engine.clone(), source.clone())
                .with_callback_base_url(adam_test_runtime::TEST_DEPLOYMENT_ORIGIN),
        );
        adam_session::install_default_prepared_tool_lowering(
            adam_subagents::dynamic_tools::prepared_tool_lowering_fn(),
        );
        let bundle =
            adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(&source, None)
                .await
                .unwrap();
        assert_eq!(
            bundle.node.agent.hooks.len(),
            2,
            "both real authored hook subscribers are registered"
        );
        let definitions = std::iter::once(&bundle.graph.root)
            .chain(bundle.graph.nodes_by_node_id.values())
            .flat_map(|node| node.tool_registry.tools_by_name.values())
            .filter_map(|registered| registered.definition.definition.as_ref());
        adam_session::register_workflow_tools(definitions);
        let worker = worker.then(|| engine.spawn_worker());
        Self {
            runtime,
            engine,
            worker,
        }
    }
    pub async fn shutdown(self) {
        if let Some(worker) = self.worker {
            worker.shutdown().await;
        }
    }
}

pub(super) struct Fixture {
    pub runtime: Arc<SessionRuntime>,
    pub engine: Arc<Engine>,
}
impl Fixture {
    pub fn new(owner: &Owner) -> Self {
        Self {
            runtime: owner.runtime.clone(),
            engine: owner.engine.clone(),
        }
    }
    pub async fn create(&self, command: &str) -> String {
        self.create_in_mode(command, RunMode::Task).await
    }
    pub async fn create_in_mode(&self, command: &str, mode: RunMode) -> String {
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
            .find(|c| c.name == "opening")
            .unwrap()
            .adapter
            .clone()
            .unwrap();
        let handle = self
            .runtime
            .create_session(RunInput {
                continuation_token: Some(format!("cancellable:{command}")),
                audience_auth: Some(Some(authored::actor("opening"))),
                capabilities: Some(SessionCapabilities {
                    request_input: Some(true),
                }),
                ..RunInput::new(
                    adapter,
                    Some(authored::actor("opening")),
                    RunInputMessage {
                        message: Some(UserContent::text(command)),
                        ..Default::default()
                    },
                    mode,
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
                    accepted_deployment_id: Some(adam_test_runtime::TEST_DEPLOYMENT_ID.into()),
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

    pub async fn assert_held_question(
        &self,
        id: &str,
        request: &str,
    ) -> adam_harness::proxy_input_requests::ProxyInputRequest {
        let (turn, route) = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let steps = self.engine.store().list_steps(id).await.unwrap();
                for output in steps.iter().rev().filter_map(|step| step.output.as_ref()) {
                    let output = output.get("ok").unwrap_or(output);
                    let Some(state) = output.get("sessionState") else { continue };
                    let durable: adam_session::durable_session_store::DurableSessionState = serde_json::from_value(state.clone()).unwrap();
                    let session = adam_session::durable_session_store::read_durable_session(&durable).unwrap();
                    let routes = adam_harness::proxy_input_requests::get_proxy_input_requests(session.state.as_ref());
                    let Some(route) = routes.get(request) else { continue };
                    assert_eq!(durable.session_id, id);
                    assert!(!durable.emission_state.turn_id.is_empty());
                    if let Some(answer) = &route.answer_hook {
                        let run = self.engine.store().get_run(&answer.run_id).await.unwrap();
                        assert!(!run.status.is_terminal(), "real workflow question remains unfinished");
                        let journal = adam_workflow::store::load_all_events(self.engine.store().as_ref(), &answer.run_id).await.unwrap();
                        assert!(journal.iter().any(|event| matches!(&event.data, adam_workflow::EventData::HookCreated {token,..} if token == request)));
                    } else if let Some(remote) = &route.remote_interaction {
                        assert!(self.bindings(id).await.iter().any(|record| record["kind"] == "versionedStarted" && record["child_session_id"] == remote.child_session_id), "actual current opening retained before its answer");
                    } else {
                        let owner = route.request_owner.as_ref().expect("actual delegated request owner");
                        let driver = self.engine.store().get_run(&owner.child_session_id).await.unwrap();
                        assert!(!driver.status.is_terminal(), "actual blocking driver remains unfinished");
                        let workflow_owner = driver.input["session"]["id"] == id && driver.input["callId"] == owner.call_id;
                        let session_owner = driver.workflow_name == "workflow//eve//workflowEntry"
                            && self.events(id).await.iter().any(|event| event["type"] == "subagent.called"
                                && event["data"]["childSessionId"] == owner.child_session_id
                                && event["data"]["callId"] == owner.call_id);
                        assert!(workflow_owner || session_owner, "private owner matches the actual rooted workflow or native child invocation");
                        assert!(!route.child_continuation_token.is_empty(), "native delegated reply route is retained");
                    }
                    return (durable.emission_state.turn_id, route.clone());
                }
                tokio::task::yield_now().await;
            }
        }).await.expect("actual private pending question must commit before the answer");
        assert_eq!(
            self.engine.store().get_run(id).await.unwrap().status,
            adam_workflow::RunStatus::Running
        );
        let events = self.events(id).await;
        assert!(
            !events
                .iter()
                .any(|event| event["type"] == "turn.completed" && event["data"]["turnId"] == turn),
            "the actual question turn has not emitted a terminal boundary"
        );
        assert!(
            events
                .iter()
                .any(|event| event["type"] == "input.requested" && event["data"]["turnId"] == turn)
        );
        route
    }

    /// Reads actual committed producer state; never constructs a prompt or grants authority.
    pub async fn assert_fresh_question(&self, id: &str, requests: &[String]) -> String {
        let turn = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let steps = self.engine.store().list_steps(id).await.unwrap();
                let latest = steps.iter().rev().find_map(|step| {
                    let output = step.output.as_ref()?;
                    output.get("ok").unwrap_or(output).get("sessionState")
                });
                if let Some(state) = latest {
                    let durable: adam_session::durable_session_store::DurableSessionState =
                        serde_json::from_value(state.clone()).unwrap();
                    let session = durable.session();
                    let harness = adam_harness::types::HarnessSession {
                        session_id: session.session_id.clone(),
                        state: session.state.clone(),
                        history: session.history.clone(),
                        ..Default::default()
                    };
                    let Some(hold) =
                        adam_harness::prompt_selection::current_question_hold(&harness).unwrap()
                    else {
                        continue;
                    };
                    if !requests.iter().all(|id| hold.request_ids.contains(id)) {
                        continue;
                    }
                    let cuts = session
                        .state
                        .as_ref()
                        .unwrap()
                        .get("eve.runtime.heldRequestAdmission")
                        .unwrap();
                    for owner in &hold.owners {
                        let position = &cuts[owner]["position"];
                        assert_eq!(position["sessionId"], id);
                        assert_eq!(
                            position["runId"], id,
                            "saved cuts belong to the actual native Session workflow run"
                        );
                        assert!(position["slot"].as_u64().is_some_and(|slot| slot > 0));
                    }
                    assert_eq!(hold.turn_id, durable.emission_state.turn_id);
                    return hold.turn_id;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("fresh native Conversation question and publication cuts commit");
        let events = self.events(id).await;
        assert!(!events.iter().any(|event| matches!(
            event["type"].as_str(),
            Some("turn.completed" | "turn.cancelled")
        ) && event["data"]["turnId"] == turn));
        assert!(
            !self
                .engine
                .store()
                .get_run(id)
                .await
                .unwrap()
                .status
                .is_terminal()
        );
        turn
    }

    pub async fn event_slots(&self) -> BTreeMap<String, u64> {
        let runs = self
            .engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 1000,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!runs.has_more);
        let mut slots = BTreeMap::new();
        for run in runs.data {
            let journal =
                adam_workflow::store::load_all_events(self.engine.store().as_ref(), &run.run_id)
                    .await
                    .unwrap();
            slots.insert(run.run_id, journal.last().map_or(0, |event| event.slot));
        }
        slots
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

    pub async fn wait_event(&self, id: &str, kind: &str, after: usize) -> Value {
        self.wait_event_with_timeout(id, kind, after, Duration::from_secs(15))
            .await
    }
    pub async fn wait_event_with_timeout(
        &self,
        id: &str,
        kind: &str,
        after: usize,
        timeout: Duration,
    ) -> Value {
        tokio::time::timeout(timeout, async {
            loop {
                let events = self.events(id).await;
                if let Some(event) = events
                    .iter()
                    .skip(after)
                    .find(|event| event["type"] == kind)
                {
                    return event.clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("missing {kind} in {id}"))
    }
}

pub(super) fn assert_subscribers(observed: &Observations, parent: &str, event_type: &str) {
    let hooks = observed.hooks.lock().unwrap();
    let cancel = hooks
        .iter()
        .position(|h| {
            h["session"] == parent
                && h["subscriber"] == "cancel"
                && h["event"]["type"] == event_type
        })
        .unwrap();
    assert_eq!(hooks[cancel]["accepted"], true);
    assert_eq!(hooks[cancel]["auth"]["principalId"], "alice");
    assert_eq!(hooks[cancel]["initiator"]["principalId"], "alice");
    if event_type == "message.received" {
        assert_eq!(
            hooks[cancel]["auth"]["attributes"]["acceptedSource"],
            "answer-owner"
        );
        assert!(
            hooks[cancel]["event"]["meta"]["deliveryIds"]
                .as_array()
                .is_some_and(|ids| !ids.is_empty()),
            "answer hook retains joined original delivery IDs"
        );
    }
    assert!(
        hooks.iter().skip(cancel + 1).any(|h| h["session"] == parent
            && h["subscriber"] == "later"
            && h["event"] == hooks[cancel]["event"]),
        "a later authored subscriber observes the same event after cancel request"
    );
}
