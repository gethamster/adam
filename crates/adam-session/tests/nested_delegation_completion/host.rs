use super::*;

pub struct Globals;
impl Globals {
    pub async fn lock() -> tokio::sync::MutexGuard<'static, ()> {
        static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        LOCK.lock().await
    }
}

type CancelledNotices = Arc<Mutex<Vec<(String, Option<adam_protocol::TokenUsage>)>>>;

#[derive(Clone, Default)]
pub struct Notices(Arc<Mutex<Vec<(String, SettledTurn)>>>, CancelledNotices);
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
    pub clock: Arc<adam_workflow::SystemClock>,
    store: Arc<SqliteStore>,
    worker: adam_workflow::WorkerHandle,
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
        Self::open_with_fault_mode(path, model, notices, timeout, None)
            .await
            .0
    }
    pub async fn open_with_call_start_fault(
        path: &Path,
        model: MockModel,
        notices: Notices,
        mode: adam_workflow::testing::ChaosMode,
    ) -> (Self, Arc<adam_workflow::testing::ChaosStore>) {
        let (fixture, fault) =
            Self::open_with_fault_mode(path, model, notices, None, Some(mode)).await;
        (fixture, fault.expect("requested native fault store"))
    }
    async fn open_with_fault_mode(
        path: &Path,
        model: MockModel,
        notices: Notices,
        timeout: Option<i64>,
        mode: Option<adam_workflow::testing::ChaosMode>,
    ) -> (Self, Option<Arc<adam_workflow::testing::ChaosStore>>) {
        install_default_model_resolver(Arc::new(MockResolver(model)));
        set_default_child_session_runtime(Arc::new(notices));
        let clock = Arc::new(adam_workflow::SystemClock);
        let store = Arc::new(
            SqliteStore::open(path)
                .await
                .expect("SQLite fixture")
                .with_clock(clock.clone()),
        );
        let fault = mode.map(|mode| {
            Arc::new(
                adam_workflow::testing::ChaosStore::new(
                    store.clone() as Arc<dyn WorldStore>,
                    usize::MAX,
                    mode,
                )
                .with_stream_event_failures(
                    adam_workflow::store::SESSION_LINES_STREAM,
                    "call.started",
                    1,
                ),
            )
        });
        let shared: Arc<dyn WorldStore> = match &fault {
            Some(fault) => fault.clone(),
            None => store.clone(),
        };
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::with_clock(
            shared,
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
        let worker = engine.spawn_worker();
        (
            Self {
                worker,
                runtime,
                engine,
                clock,
                store,
            },
            fault,
        )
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
    pub async fn settle(&self) {
        self.settle_with_failure(false).await;
    }
    pub async fn settle_with_refusal(&self) {
        self.settle_with_failure(true).await;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native host coordination outside workflow bodies"
    )]
    async fn settle_with_failure(&self, allow_failed: bool) {
        let result = tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, async {
            let mut last = None;
            let mut stable = 0;
            loop {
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
                assert!(
                    allow_failed
                        || !runs
                            .iter()
                            .any(|run| run.status == adam_workflow::RunStatus::Failed),
                    "failed native run: {runs:?}"
                );
                let mut active = false;
                for run in runs.iter().filter(|run| !run.status.is_terminal()) {
                    active |= run.status == adam_workflow::RunStatus::Pending;
                    active |= self
                        .engine
                        .store()
                        .list_steps(&run.run_id)
                        .await
                        .unwrap()
                        .iter()
                        .any(|step| {
                            matches!(
                                step.status,
                                adam_workflow::StepStatus::Pending
                                    | adam_workflow::StepStatus::Running
                            )
                        });
                }
                let cut = runs
                    .iter()
                    .map(|run| (&run.run_id, run.event_count))
                    .collect::<Vec<_>>();
                let cut = serde_json::to_string(&cut).unwrap();
                if !active && last.as_ref() == Some(&cut) {
                    stable += 1;
                    if stable == 3 {
                        return;
                    }
                } else {
                    stable = 0;
                }
                last = Some(cut);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        if result.is_err() {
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
            for run in runs {
                let steps = self.engine.store().list_steps(&run.run_id).await.unwrap();
                eprintln!(
                    "native settle run={} workflow={} status={:?} steps={:?}",
                    run.run_id,
                    run.workflow_name,
                    run.status,
                    steps
                        .iter()
                        .map(|step| (&step.step_name, step.status, step.attempt))
                        .collect::<Vec<_>>()
                );
            }
        }
        result.expect("bounded native task settling");
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native host coordination outside workflow bodies"
    )]
    pub async fn finish_control<F, Fut>(&self, completed: F)
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        let result = tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, async {
            loop {
                if completed().await {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        if result.is_err() {
            self.log_control_metadata().await;
        }
        result.expect("actual native control reaches its completion boundary");
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native host coordination outside workflow bodies"
    )]
    pub async fn expire_at_recorded_deadline(&self, id: &str) {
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
        let deadline = runs
            .iter()
            .filter(|run| !run.status.is_terminal())
            .filter_map(|run| {
                serde_json::from_value::<
                    adam_session::session::timeout_workflow::SessionTimeoutWorkflowInput,
                >(run.input.clone())
                .ok()
            })
            .filter(|input| input.owner_run_id == id)
            .map(|input| input.deadline)
            .max()
            .expect("actual owning session timeout deadline");
        let remaining = deadline - adam_workflow::Clock::now(self.clock.as_ref());
        if let Ok(remaining) = remaining.to_std() {
            tokio::time::sleep(remaining + Duration::from_millis(1)).await;
        }
    }
    pub async fn log_control_metadata(&self) {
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
        for run in runs {
            let lease: (Option<String>, Option<String>, Option<String>) = sqlx::query_as(
                "SELECT wake_at, lease_worker, lease_expires_at FROM runs WHERE run_id = ?",
            )
            .bind(&run.run_id)
            .fetch_one(self.store.pool())
            .await
            .unwrap();
            eprintln!(
                "native lease run={} wake/worker/expiry={lease:?}",
                run.run_id
            );
            let waits = self.engine.store().list_waits(&run.run_id).await.unwrap();
            eprintln!(
                "native waiting run={} waits={:?}",
                run.run_id,
                waits
                    .iter()
                    .filter(|wait| wait.status == adam_workflow::WaitStatus::Waiting)
                    .map(|wait| (&wait.wait_id, wait.resume_at))
                    .collect::<Vec<_>>()
            );
            let steps = self.engine.store().list_steps(&run.run_id).await.unwrap();
            eprintln!(
                "native control run={} workflow={} status={:?} deadline={:?} clock={} steps={:?}",
                run.run_id,
                run.workflow_name,
                run.status,
                run.input.get("deadline"),
                adam_workflow::Clock::now(self.clock.as_ref()),
                steps
                    .iter()
                    .map(|step| (&step.step_name, step.status, step.attempt))
                    .collect::<Vec<_>>()
            );
        }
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
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native host coordination outside workflow bodies"
    )]
    pub async fn close(self) {
        tokio::time::timeout(crate::drive_limit::DRIVE_LIMIT, self.worker.shutdown())
            .await
            .expect("native worker reaches a durable shutdown boundary");
        drop(self.runtime);
        drop(self.engine);
        self.store.pool().close().await;
        clear_default_child_session_runtime();
    }
}
