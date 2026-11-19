use super::*;

pub struct Globals;
impl Globals {
    pub async fn lock() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        LOCK.lock().await
    }
}

#[derive(Clone, Default)]
pub struct Notices(
    Arc<Mutex<Vec<(String, SettledTurn)>>>,
    Arc<Mutex<Vec<(String, Option<adam_protocol::TokenUsage>)>>>,
);
impl Notices {
    pub fn answers(&self) -> Vec<(String, SettledTurn)> {
        self.0.lock().unwrap().clone()
    }
    pub fn cancelled(&self) -> Vec<(String, Option<adam_protocol::TokenUsage>)> {
        self.1.lock().unwrap().clone()
    }
}
impl ChildSessionRuntime for Notices {
    fn resolve_initial_turn_caller<'a>(
        &'a self,
        context: &'a JsonObject,
    ) -> adam_definitions::BoxFuture<'a, SessionResult<Option<TurnCaller>>> {
        Box::pin(async move {
            let Some(value) =
                context.get(adam_context::key_names::SESSION_CALLBACK_CONTEXT_KEY_NAME)
            else {
                return Ok(None);
            };
            let callback: SessionCallback = serde_json::from_value(value.clone())?;
            Ok(Some(TurnCaller {
                activity_observer: None,
                call_id: callback.call_id,
                subagent_name: callback.subagent_name,
                task_id: callback.task_id,
                reply_to: TurnReplyTo::Callback {
                    token: callback.token,
                    url: callback.url,
                },
            }))
        })
    }
    fn notify_turn_caller<'a>(
        &'a self,
        input: NotifyTurnCallerInput,
    ) -> adam_definitions::BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            self.0
                .lock()
                .unwrap()
                .push((input.caller.call_id, input.settled));
            Ok(())
        })
    }
    fn notify_cancelled_task_caller<'a>(
        &'a self,
        caller: Option<TurnCaller>,
        _: &'a str,
        usage: Option<adam_protocol::TokenUsage>,
    ) -> adam_definitions::BoxFuture<'a, SessionResult<()>> {
        Box::pin(async move {
            if let Some(caller) = caller {
                self.1.lock().unwrap().push((caller.call_id, usage));
            }
            Ok(())
        })
    }
}

struct MockResolver(MockModel);
impl ModelResolver for MockResolver {
    fn resolve(
        &self,
        _: &adam_context::keys::RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(Arc::new(model) as adam_model::SharedModel) })
    }
}

pub struct Fixture {
    pub runtime: Arc<SessionRuntime>,
    pub engine: Arc<Engine>,
    pub clock: Arc<adam_workflow::ManualClock>,
    store: Arc<SqliteStore>,
}
impl Fixture {
    pub async fn open(path: &Path, model: MockModel, notices: Notices) -> Self {
        Self::open_with_timeout(path, model, notices, None).await
    }
    pub async fn open_with_timeout(
        path: &Path,
        model: MockModel,
        notices: Notices,
        timeout: Option<i64>,
    ) -> Self {
        install_default_model_resolver(Arc::new(MockResolver(model)));
        set_default_child_session_runtime(Arc::new(notices));
        let clock = Arc::new(adam_workflow::ManualClock::new(chrono::Utc::now()));
        let store = Arc::new(
            SqliteStore::open(path)
                .await
                .expect("SQLite fixture")
                .with_clock(clock.clone()),
        );
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::with_clock(
            store.clone() as Arc<dyn WorldStore>,
            registry,
            EngineConfig {
                park_after: Duration::ZERO,
                poll_interval: Duration::from_millis(1),
                ..EngineConfig::for_deployment("nested-delegation-completion")
            },
            clock.clone(),
        );
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                session_timeout_ms: Some(timeout),
                compiled_artifacts_source: RuntimeCompiledArtifactsSource::bundled(),
                ..Default::default()
            },
        );
        Self {
            runtime,
            engine,
            clock,
            store,
        }
    }
    pub async fn start(
        &self,
        text: &str,
        caller: Option<TurnCaller>,
        policy: TaskDeliveryPolicy,
    ) -> String {
        let callback = caller.map(|caller| {
            let TurnReplyTo::Callback { token, url } = caller.reply_to else {
                panic!("fixture callback")
            };
            SessionCallback {
                call_id: caller.call_id,
                subagent_name: caller.subagent_name,
                task_id: caller.task_id,
                token,
                url,
            }
        });
        self.runtime
            .create_session(RunInput {
                callback,
                auth: Some(principal()),
                task_delivery_policy: Some(policy),
                continuation_token: Some(format!("http:nested-{text}")),
                ..RunInput::new(
                    ChannelAdapter::bare("http"),
                    None,
                    RunInputMessage {
                        message: Some(UserContent::text(text)),
                        ..Default::default()
                    },
                    RunMode::Conversation,
                )
            })
            .await
            .expect("accepted session")
            .session_id
    }
    pub async fn send(&self, id: &str, text: &str, caller: Option<TurnCaller>) {
        let result = self
            .runtime
            .dispatch_session(
                id,
                SessionCommand::Send(SendCommand {
                    auth: Some(Some(principal())),
                    caller,
                    turn_policy: Some(adam_protocol::TurnPolicy::Queue),
                    payload: DeliverPayload {
                        message: Some(UserContent::text(text)),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .expect("send through actual inbox");
        assert!(
            matches!(
                result,
                SessionCommandResult::Send(SessionSendCommandResult::Accepted { .. })
            ),
            "{result:?}"
        );
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native fixture host drives all real task and session workflows without a worker service"
    )]
    pub async fn settle(&self) {
        tokio::time::timeout(Duration::from_secs(20), async {
            for _ in 0..256 {
                let runs = self
                    .engine
                    .store()
                    .list_runs(adam_workflow::store::ListRunsParams {
                        limit: 1000,
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .data;
                let before = runs.iter().map(|r| r.event_count).sum::<u64>();
                for run in runs.iter().filter(|r| !r.status.is_terminal()) {
                    self.engine
                        .drive(&run.run_id)
                        .await
                        .expect("drive real workflow");
                }
                let after = self
                    .engine
                    .store()
                    .list_runs(adam_workflow::store::ListRunsParams {
                        limit: 1000,
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .data;
                assert!(
                    !after
                        .iter()
                        .any(|r| matches!(r.status, adam_workflow::RunStatus::Failed)),
                    "failed native run: {after:?}"
                );
                if before == after.iter().map(|r| r.event_count).sum::<u64>() {
                    return;
                }
            }
            panic!("native workflows did not reach a durable park")
        })
        .await
        .expect("bounded native task settling");
    }
    pub fn assert_gates(&self, gates: &Gates, labels: &[&str]) {
        assert_eq!(
            gates
                .lock()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            labels
        );
    }
    pub async fn release(&self, gates: &Gates, label: &str) {
        let token = gates
            .lock()
            .unwrap()
            .get(label)
            .expect("real authored body opened gate")
            .clone();
        self.engine
            .resume_hook(
                &token,
                json!({"method":"POST","url":"https://fixture.invalid/release"}),
            )
            .await
            .expect("release actual durable webhook");
        self.settle().await;
    }
    pub async fn event_values(&self, id: &str) -> Vec<Value> {
        self.runtime
            .get_event_snapshot(id, Default::default())
            .await
            .unwrap()
            .map(|event| serde_json::to_value(event.unwrap()).unwrap())
            .collect()
            .await
    }
    pub async fn turn_ids(&self, id: &str) -> Vec<Value> {
        self.event_values(id)
            .await
            .into_iter()
            .filter(|e| e["type"] == "turn.started")
            .map(|e| e["data"]["turnId"].clone())
            .collect()
    }
    pub async fn assert_task_working(&self, id: &str, label: &str) {
        let runs = self
            .engine
            .store()
            .list_runs(adam_workflow::store::ListRunsParams {
                limit: 1000,
                ..Default::default()
            })
            .await
            .unwrap()
            .data;
        let task = runs
            .iter()
            .find(|run| run.input["input"]["label"] == label)
            .unwrap_or_else(|| panic!("no dispatched workflow for {label}: {runs:?}"));
        assert!(
            !task.status.is_terminal(),
            "{label} must remain live for {id}"
        );
    }
    pub async fn close(self) {
        drop(self.runtime);
        drop(self.engine);
        self.store.pool().close().await;
        clear_default_child_session_runtime();
    }
}
