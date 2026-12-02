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
use std::collections::{BTreeMap, BTreeSet};

struct Fixture {
    runtime: Arc<SessionRuntime>,
    engine: Arc<Engine>,
    store: Arc<SqliteStore>,
    worker: WorkerHandle,
    origin: String,
    log: Log,
}

impl Fixture {
    async fn open(root: &Path, origin: &str, log: Log) -> Self {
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
                ..EngineConfig::for_deployment("dynamic-remote-native-cold")
            },
        );
        let source = RuntimeCompiledArtifactsSource::bundled();
        install_subagent_runtime(
            SubagentTierConfig::new(engine.clone(), source.clone())
                .with_callback_base_url("https://parent.fixture"),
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
            worker,
            origin: origin.into(),
            log,
        }
    }

    async fn opening_adapter(&self, tenant: &str) -> adam_channel::ChannelAdapter {
        let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &RuntimeCompiledArtifactsSource::bundled(),
            None,
        )
        .await
        .unwrap();
        let name = format!("opening-{tenant}");
        let channel = bundle
            .node
            .channels
            .iter()
            .find(|channel| channel.name == name)
            .expect("the actual compiled opening channel exists");
        assert_eq!(channel.logical_path, format!("channels/{name}.ts"));
        let adapter = channel
            .adapter
            .clone()
            .expect("the opening route retains its adapter");
        assert_eq!(adapter.kind, format!("channel:{name}"));
        assert!(
            bundle
                .adapter_registry
                .adapters_by_kind
                .contains_key(&adapter.kind)
        );
        adapter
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
                SessionHandleMetadata::default(),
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
                Some("Bearer owner") => Some(authored::actor("rotated")),
                Some("Bearer stranger") => {
                    let mut actor = authored::actor("stranger");
                    actor.principal_id = "mallory".into();
                    Some(actor)
                }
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

    async fn proxy(
        &self,
        parent: &str,
        call: &str,
        child: &str,
        authorization: Option<&str>,
    ) -> u16 {
        let path =
            adam_protocol::routes::create_eve_subagent_stream_route_path(parent, call, child);
        let request = ChannelRequest::new(
            http::Method::GET,
            format!("https://parent.fixture{path}").parse().unwrap(),
        );
        let request = if let Some(auth) = authorization {
            request.with_header("authorization", auth)
        } else {
            request
        };
        let response = self
            .route(
                adam_protocol::routes::EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
                request,
                BTreeMap::from([
                    ("parentSessionId".into(), parent.into()),
                    ("callId".into(), call.into()),
                    ("childSessionId".into(), child.into()),
                ]),
            )
            .await;
        let status = response.status.as_u16();
        if response.status.is_success() {
            assert_eq!(response.collect_body().await.unwrap(), "fixture-stream\n");
        }
        status
    }

    async fn send(&self, parent: &str, body: Value) {
        let response = self
            .route(
                adam_protocol::routes::EVE_SESSION_ROUTE_PATTERN,
                ChannelRequest::new(
                    http::Method::POST,
                    format!("https://parent.fixture/eve/v1/session/{parent}")
                        .parse()
                        .unwrap(),
                )
                .with_header("authorization", "Bearer owner")
                .with_json_body(&body),
                BTreeMap::from([("sessionId".into(), parent.into())]),
            )
            .await;
        assert_eq!(
            response.status,
            StatusCode::ACCEPTED,
            "{}",
            String::from_utf8_lossy(&response.body_bytes())
        );
    }

    async fn callback(&self, request: &Value, tenant: &str, question: bool) {
        let callback = &request["body"]["callback"];
        let child_token = format!(
            "eve:eve:op:{}",
            if tenant == "a" { "a" } else { "b" }.repeat(32)
        );
        let body = if question {
            json!({"kind":"task.input-requested","callId":callback["callId"],"childSessionId":format!("child-{tenant}"),"subagentName":"selected","taskId":callback["taskId"].as_str().unwrap_or("remote-question"),"childContinuationToken":child_token,
                "event":{"requests":[{"action":{"callId":format!("question-{tenant}"),"input":{},"kind":"tool-call","toolName":"ask"},"kind":"question","prompt":"Continue?","requestId":format!("question-{tenant}"),"allowFreeform":false,"options":[{"id":"yes","label":"Yes"}]}],"sequence":0,"stepIndex":0,"turnId":format!("child-turn-{tenant}")}})
        } else {
            json!({"kind":"turn.completed","callId":callback["callId"],"sessionId":format!("child-{tenant}"),"subagentName":"selected","output":"child parked","outcome":{"kind":"parked","result":{"kind":"succeeded","output":"child parked"},"usageDelta":{"cacheReadTokens":0,"cacheWriteTokens":0,"inputTokens":0,"outputTokens":0}}})
        };
        let handler =
            adam_subagents::callback_route::session_callback_route_handler(self.engine.clone());
        let response = handler(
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
        .unwrap();
        assert_eq!(
            response.status,
            StatusCode::ACCEPTED,
            "callback: {}",
            String::from_utf8_lossy(&response.body_bytes())
        );
    }

    async fn capture(&self) -> Vec<Value> {
        reqwest::get(format!("{}/capture", self.origin))
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn wait_request(&self, tenant: &str, suffix: &str, after: usize) -> Value {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some(request) =
                    self.capture()
                        .await
                        .into_iter()
                        .skip(after)
                        .find(|request| {
                            request["path"].as_str().is_some_and(|path| {
                                path.starts_with(&format!("/{tenant}/"))
                                    && (path.ends_with(suffix)
                                        || suffix == "task-input" && path.contains("/task-input/"))
                            })
                        })
                {
                    return request;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "missing {tenant}/{suffix}; observations {:?}",
                self.log.lock().unwrap()
            )
        })
    }

    async fn events(&self, id: &str) -> Vec<Value> {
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

    async fn wait_event(&self, id: &str, kind: &str) -> Value {
        self.wait_event_after(id, kind, 0).await
    }

    async fn wait_event_after(&self, id: &str, kind: &str, after: usize) -> Value {
        let outcome = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let events = self.events(id).await;
                assert!(
                    !events
                        .iter()
                        .any(|e| e["type"] == "turn.failed" || e["type"] == "session.failed"),
                    "native parent failed: {events:?}"
                );
                if let Some(event) = events
                    .into_iter()
                    .skip(after)
                    .find(|event| event["type"] == kind)
                {
                    return event;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await;
        match outcome {
            Ok(event) => event,
            Err(_) => {
                let run = self
                    .engine
                    .get_run(id)
                    .get()
                    .await
                    .map(|run| (run.status, run.error));
                panic!(
                    "missing {kind} in {id}; native run {run:?}; observations {:?}",
                    self.log.lock().unwrap()
                )
            }
        }
    }

    async fn wait_rotated_turn_checkpoint(&self, id: &str, prior: &BTreeSet<String>) {
        let mut exact_step = None;
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let steps = self.engine.store().list_steps(id).await.unwrap();
                let current: Vec<_> = steps
                    .iter()
                    .filter(|step| {
                        step.step_name == "turnStep"
                            && !prior.contains(&step.step_id)
                            && step.input["sessionState"]["sessionId"] == id
                            && step.input["input"]["delivery"]["payloads"]
                                .as_array()
                                .is_some_and(|payloads| {
                                    payloads
                                        .iter()
                                        .any(|payload| payload["message"] == "rotate parent")
                                })
                    })
                    .collect();
                assert!(
                    current.len() <= 1,
                    "ambiguous native rotated turn checkpoint"
                );
                if let Some(step) = current.first() {
                    if let Some(exact) = &exact_step {
                        assert_eq!(exact, &step.step_id);
                    } else {
                        eprintln!(
                            "producer checkpoint run={id} step={} status={:?} attempt={}",
                            step.step_id, step.status, step.attempt
                        );
                        self.log.lock().unwrap().push(json!({
                            "kind":"native-checkpoint-before-exit", "runId":id,
                            "stepId":step.step_id,"status":step.status,"attempt":step.attempt
                        }));
                        exact_step = Some(step.step_id.clone());
                    }
                    if step.status == adam_workflow::StepStatus::Completed {
                        eprintln!(
                            "producer checkpoint committed run={id} step={}",
                            step.step_id
                        );
                        self.log.lock().unwrap().push(json!({
                            "kind":"native-checkpoint-before-exit", "runId":id,
                            "stepId":step.step_id,"status":step.status,"attempt":step.attempt
                        }));
                        break;
                    }
                    assert_eq!(step.status, adam_workflow::StepStatus::Running);
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the exact rotated turn must commit before process exit");
    }

    async fn close(self) {
        self.worker.shutdown().await;
        drop(self.runtime);
        drop(self.engine);
        self.store.pool().close().await;
    }
}

pub(super) async fn run(root: &Path, phase: &str, settings: &Value, log: Log) -> Value {
    let origin = settings["origin"].as_str().unwrap();
    let case = settings["case"].as_str().unwrap();
    let prior = if phase == "produce" {
        Value::Null
    } else {
        read(&root.join("produce.json"))
    };
    authored::install(origin, phase, case, log.clone(), &prior);
    let fixture = Fixture::open(root, origin, log.clone()).await;
    let mut parents = serde_json::Map::new();
    let mut rejected_credentials = 0;
    let mut restoration_memos = 0;
    let mut opening_memos = 0;
    if phase == "produce" {
        for tenant in ["a", "b"] {
            let before = fixture.capture().await.len();
            let handle = fixture
                .runtime
                .create_session(RunInput {
                    continuation_token: Some(format!("fixture:{tenant}")),
                    audience_auth: Some(Some(authored::actor(tenant))),
                    capabilities: Some(SessionCapabilities {
                        request_input: Some(true),
                    }),
                    ..RunInput::new(
                        fixture.opening_adapter(tenant).await,
                        Some(authored::actor(tenant)),
                        RunInputMessage {
                            message: Some(UserContent::text(format!("open-{tenant}"))),
                            ..Default::default()
                        },
                        RunMode::Conversation,
                    )
                })
                .await
                .unwrap();
            let id = handle.session_id.clone();
            drop(handle);
            fixture.wait_event(&id, "step.started").await;
            let request = fixture
                .wait_request(tenant, "/eve/v1/session", before)
                .await;
            let called = fixture.wait_event(&id, "subagent.called").await;
            fixture.callback(&request, tenant, true).await;
            fixture.wait_event(&id, "input.requested").await;
            parents.insert(tenant.into(),json!({"sessionId":id,"agentId":called["data"]["agentId"],"callId":called["data"]["callId"],"childSessionId":called["data"]["childSessionId"],"events":fixture.events(&id).await,"start":{"body":request["body"]}}));
        }
        opening_memos = log
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry["kind"] == "memo")
            .count();
        // Advance each real parent's accepted auth and turn before the process exits. Cold
        // reconstruction must still use the earlier opening frame for both children.
        for tenant in ["a", "b"] {
            let id = parents[tenant]["sessionId"].as_str().unwrap().to_string();
            let boundary = fixture.events(&id).await.len();
            let prior_steps = fixture
                .engine
                .store()
                .list_steps(&id)
                .await
                .unwrap()
                .into_iter()
                .map(|step| step.step_id)
                .collect();
            fixture.send(&id, json!({"message":"rotate parent"})).await;
            fixture
                .wait_event_after(&id, "message.completed", boundary)
                .await;
            fixture
                .wait_rotated_turn_checkpoint(&id, &prior_steps)
                .await;
            parents.get_mut(tenant).unwrap()["events"] = json!(fixture.events(&id).await);
        }
    } else {
        for tenant in ["a", "b"] {
            let parent = &prior["parents"][tenant];
            let id = parent["sessionId"].as_str().unwrap();
            let call = parent["callId"].as_str().unwrap();
            let child = parent["childSessionId"].as_str().unwrap();
            if case == "truncated" {
                fixture
                    .engine
                    .writable(id, Some("eve.internal.remoteChildBindings.v1"))
                    .write(b"{\"kind\":\"prepare\"".to_vec())
                    .await
                    .unwrap();
            }
            let credentials_before = log
                .lock()
                .unwrap()
                .iter()
                .filter(|entry| entry["kind"] == "credential")
                .count();
            assert_eq!(fixture.proxy(id, call, child, None).await, 401);
            assert_eq!(
                fixture
                    .proxy(id, call, child, Some("Bearer stranger"))
                    .await,
                403
            );
            assert_eq!(
                fixture
                    .proxy(id, "wrong-call", child, Some("Bearer owner"))
                    .await,
                404
            );
            assert_eq!(
                fixture
                    .proxy(id, call, "wrong-child", Some("Bearer owner"))
                    .await,
                404
            );
            let other = prior["parents"][if tenant == "a" { "b" } else { "a" }]["sessionId"]
                .as_str()
                .unwrap();
            assert_eq!(
                fixture
                    .proxy(other, call, child, Some("Bearer owner"))
                    .await,
                404
            );
            rejected_credentials += log
                .lock()
                .unwrap()
                .iter()
                .filter(|entry| entry["kind"] == "credential")
                .count()
                - credentials_before;
            assert_eq!(
                fixture.proxy(id, call, child, Some("Bearer owner")).await,
                if case == "restored" { 200 } else { 404 }
            );
            if case == "restored" {
                let event = fixture.wait_event(id, "input.requested").await;
                let request_id = event["data"]["requests"][0]["requestId"].clone();
                let before = fixture.capture().await.len();
                fixture
                    .send(
                        id,
                        json!({"inputResponses":[{"requestId":request_id,"optionId":"yes"}]}),
                    )
                    .await;
                fixture.wait_request(tenant, "task-input", before).await;
            }
            let mut saved = parent.clone();
            saved["events"] = json!(fixture.events(id).await);
            parents.insert(tenant.into(), saved);
        }
        restoration_memos = log
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry["kind"] == "memo")
            .count();
        if case == "restored" {
            for tenant in ["a", "b"] {
                let parent = &prior["parents"][tenant];
                let id = parent["sessionId"].as_str().unwrap();
                // The parent already completed messages before the restart; wait for the one
                // that settles this child's parked turn, so the next message opens a new turn
                // instead of steering the still-active child task.
                let boundary = fixture.events(id).await.len();
                fixture.callback(&parent["start"], tenant, false).await;
                fixture
                    .wait_event_after(id, "message.completed", boundary)
                    .await;
                let before = fixture.capture().await.len();
                fixture
                    .send(id, json!({"message":format!("continue-{tenant}")}))
                    .await;
                let request = fixture
                    .wait_request(tenant, &format!("/session/child-{tenant}"), before)
                    .await;
                fixture.callback(&request, tenant, false).await;
                let events = fixture.events(id).await;
                let original = parent["events"].as_array().unwrap();
                assert_eq!(
                    &events[..original.len()],
                    original,
                    "the durable public stream retains its prefix"
                );
                parents.get_mut(tenant).unwrap()["events"] = json!(events);
            }
        }
    }
    fixture.close().await;
    json!({"pid":std::process::id(),"binarySha256":binary_digest(),"parents":parents,"observations":*log.lock().unwrap(),"openingMemoProducers":opening_memos,"rejectedCredentials":rejected_credentials,"restorationMemoProducers":restoration_memos})
}
