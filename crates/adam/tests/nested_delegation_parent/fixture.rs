use super::*;

struct Resolver(MockModel);
impl ModelResolver for Resolver {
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

pub(super) struct Fixture {
    pub runtime: Arc<SessionRuntime>,
    pub engine: Arc<Engine>,
    pub clock: Arc<adam_workflow::SystemClock>,
    store: Arc<SqliteStore>,
    worker: adam_workflow::WorkerHandle,
    pub report_fault: Option<Arc<adam_workflow::testing::ChaosStore>>,
}
impl Fixture {
    pub async fn open(path: &Path, model: MockModel, callback_origin: Option<&str>) -> Self {
        Self::open_with_timeout(path, model, callback_origin, None).await
    }
    pub async fn open_with_timeout(
        path: &Path,
        model: MockModel,
        callback_origin: Option<&str>,
        child_timeout: Option<i64>,
    ) -> Self {
        Self::open_inner(path, model, callback_origin, child_timeout, true, None).await
    }
    pub async fn open_peer(path: &Path, model: MockModel) -> Self {
        Self::open_inner(path, model, None, None, false, None).await
    }
    pub async fn open_report(
        path: &Path,
        model: MockModel,
        callback_origin: Option<&str>,
        install_tier: bool,
        fault: Option<adam_workflow::testing::ChaosMode>,
    ) -> Self {
        Self::open_inner(path, model, callback_origin, None, install_tier, fault).await
    }
    async fn open_inner(
        path: &Path,
        model: MockModel,
        callback_origin: Option<&str>,
        child_timeout: Option<i64>,
        install_tier: bool,
        report_fault_mode: Option<adam_workflow::testing::ChaosMode>,
    ) -> Self {
        adam_session::node_step::install_default_model_resolver(Arc::new(Resolver(model)));
        let clock = Arc::new(adam_workflow::SystemClock);
        let store = Arc::new(
            SqliteStore::open(path)
                .await
                .unwrap()
                .with_clock(clock.clone()),
        );
        if std::env::var_os("ADAM_OWNED_REPORT_DIAGNOSTIC_OUTPUT").is_some() {
            eprintln!("native_owned_report_SQLite_diagnostics={}", path.display());
        }
        let report_fault = report_fault_mode.map(|mode| {
            Arc::new(
                adam_workflow::testing::ChaosStore::new(store.clone(), usize::MAX, mode)
                    .with_stream_event_failures("default", "action.partial", 1),
            )
        });
        let engine_store: adam_workflow::store::SharedStore = report_fault.as_ref().map_or_else(
            || store.clone() as adam_workflow::store::SharedStore,
            |fault| fault.clone() as adam_workflow::store::SharedStore,
        );
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::with_clock(
            engine_store,
            registry,
            EngineConfig {
                park_after: Duration::from_millis(10),
                poll_interval: Duration::from_millis(2),
                ..EngineConfig::for_deployment("nested-parent-proof")
            },
            clock.clone(),
        );
        let mut config =
            SubagentTierConfig::new(engine.clone(), RuntimeCompiledArtifactsSource::bundled());
        config.session_timeout_ms = Some(child_timeout);
        if let Some(origin) = callback_origin {
            config = config.with_callback_base_url(origin);
        }
        if install_tier {
            adam_subagents::runtime::install_subagent_runtime(config);
            adam_session::install_default_prepared_tool_lowering(
                adam_subagents::dynamic_tools::prepared_tool_lowering_fn(),
            );
        }
        let runtime = SessionRuntime::new(
            engine.clone(),
            SessionRuntimeConfig {
                session_timeout_ms: Some(None),
                ..Default::default()
            },
        );
        let worker = engine.spawn_worker();
        Self {
            runtime,
            engine,
            clock,
            store,
            worker,
            report_fault,
        }
    }
    pub async fn start(&self, target: &str, terminal: bool) -> String {
        self.runtime
            .create_session(RunInput::new(
                adam_channel::ChannelAdapter::bare("http"),
                None,
                RunInputMessage {
                    message: Some(UserContent::text(format!(
                        "PARENT {}",
                        json!({"target":target,"terminal":terminal})
                    ))),
                    ..Default::default()
                },
                RunMode::Task,
            ))
            .await
            .unwrap()
            .session_id
    }
    pub fn report_auth() -> adam_protocol::SessionAuthContext {
        serde_json::from_value(json!({"attributes":{"ownedReport":"original"},
            "authenticator":"fixture","principalId":"alice","principalType":"user"}))
        .unwrap()
    }

    pub async fn start_report(&self, target: &str, label: &str) -> String {
        self.runtime
            .create_session(RunInput::new(
                adam_channel::ChannelAdapter::bare("http"),
                Some(Self::report_auth()),
                RunInputMessage {
                    message: Some(UserContent::text(format!(
                        "PARENT REPORT {}",
                        json!({"target":target,"report":label})
                    ))),
                    ..Default::default()
                },
                RunMode::Conversation,
            ))
            .await
            .unwrap()
            .session_id
    }

    pub async fn events(&self, id: &str) -> Vec<Value> {
        self.runtime
            .get_event_snapshot(id, Default::default())
            .await
            .unwrap()
            .map(|event| serde_json::to_value(event.unwrap()).unwrap())
            .collect()
            .await
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native report fixture observation"
    )]
    pub async fn wait_event(&self, id: &str, kind: &str, after: usize) -> Value {
        tokio::time::timeout(Duration::from_secs(40), async {
            loop {
                if let Some(event) = self
                    .events(id)
                    .await
                    .into_iter()
                    .skip(after)
                    .find(|event| event["type"] == kind)
                {
                    return event;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("actual owned report event")
    }

    pub async fn send_report_later(&self, id: &str) {
        self.runtime
            .dispatch_session(
                id,
                SessionCommand::Send(adam_protocol::SendCommand {
                    auth: Some(Some(Self::report_auth())),
                    payload: adam_protocol::DeliverPayload {
                        message: Some(UserContent::text("REPORT LATER")),
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "observe real durable report delivery before negative assertions"
    )]
    pub async fn wait_report_delivered(&self, child: &str, label: &str) {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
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
                for run in runs
                    .data
                    .iter()
                    .filter(|run| run.input["session"]["id"] == child)
                {
                    if self
                        .engine
                        .store()
                        .list_steps(&run.run_id)
                        .await
                        .unwrap()
                        .iter()
                        .any(|step| {
                            step.step_name == "resumeOwnerHook"
                                && step.status == adam_workflow::StepStatus::Completed
                                && step.input["message"]["kind"] == "report"
                                && step.input["message"]["update"]["ownedReport"] == label
                        })
                    {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("actual report delivered to its recorded workflow/task owner");
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "a test's bounded wait for an observing hook, outside durable workflow bodies"
    )]
    pub async fn assert_report_owner(&self, child: &str, event: &Value, observed: &Observations) {
        // Report hooks observe the event once it is emitted, so the hook can record just after
        // the event is readable.
        let owner = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let hooks = observed.report_hooks.lock().unwrap().clone();
                if let Some(owner) = hooks
                    .into_iter()
                    .find(|hook| hook["subscriber"] == "owner" && hook["event"] == *event)
                {
                    return owner;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("actual original report hook");
        assert_eq!(owner["session"], child);
        assert_eq!(owner["turn"], event["data"]["turnId"]);
        let models = observed.report_models.lock().unwrap().clone();
        let original = models
            .iter()
            .find(|request| request["session"] == child)
            .unwrap();
        assert_eq!(owner["auth"], original["auth"]);
        assert_eq!(owner["initiator"], original["initiator"]);
        let body: adam_protocol::StreamEventBody = serde_json::from_value(event.clone()).unwrap();
        let input = serde_json::to_value(body).unwrap();
        self.wait_completed_report(child, &input).await;
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "observe owned publication commit, not an event-write race"
    )]
    async fn wait_completed_report(&self, child: &str, input: &Value) {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let native = self.engine.store().list_steps(child).await.unwrap();
                let matching = native
                    .iter()
                    .filter(|step| {
                        step.step_name == "emitWorkflowToolRunReport" && step.input == *input
                    })
                    .collect::<Vec<_>>();
                assert!(
                    matching.len() <= 1,
                    "exact report publication is not ambiguous"
                );
                if let Some(step) = matching.first()
                    && step.status == adam_workflow::StepStatus::Completed
                {
                    assert_eq!(step.attempt, 1);
                    return;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("original report step and coordinates commit once");
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "bounded exact native failure observation"
    )]
    pub async fn wait_failed_report(&self, child: &str) {
        tokio::time::timeout(Duration::from_secs(40), async {
            loop {
                let steps = self.engine.store().list_steps(child).await.unwrap();
                if steps.iter().any(|step| {
                    step.step_name == "emitWorkflowToolRunReport"
                        && step.status != adam_workflow::StepStatus::Completed
                }) {
                    let events = self.events(child).await;
                    if events.iter().any(|event| {
                        event["type"] == "session.failed" || event["type"] == "turn.failed"
                    }) {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("publication failure must not become a successful report decision");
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
            .expect("actual child timeout owner and deadline");
        if let Ok(remaining) = (deadline - self.clock.now()).to_std() {
            tokio::time::sleep(remaining + Duration::from_millis(1)).await;
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native host coordination outside workflow bodies"
    )]
    pub async fn quiet(&self) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native host coordination outside workflow bodies"
    )]
    pub async fn wait_gates(&self, observations: &Observations, labels: &[&str]) {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if labels
                    .iter()
                    .all(|label| observations.gates.lock().unwrap().contains_key(*label))
                {
                    return;
                }
                self.assert_no_failure().await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|error| panic!("real authored gates {labels:?}: {error}"));
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native host coordination outside workflow bodies"
    )]
    pub async fn wait_model_calls(&self, model: &MockModel, n: usize) {
        tokio::time::timeout(Duration::from_secs(20), async {
            while model.calls().len() < n {
                self.assert_no_failure().await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("expected actual model progress");
        self.quiet().await;
        assert_eq!(model.calls().len(), n);
    }
    async fn assert_no_failure(&self) {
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
        for run in runs
            .iter()
            .filter(|run| run.status == adam_workflow::RunStatus::Failed)
        {
            let failures = self
                .runtime
                .get_event_snapshot(&run.run_id, Default::default())
                .await
                .unwrap()
                .filter_map(|event| async move {
                    let event = event.unwrap();
                    (event.event_type() == "session.failed")
                        .then(|| serde_json::to_value(event).unwrap()["data"].clone())
                })
                .collect::<Vec<_>>()
                .await;
            let steps = self.engine.store().list_steps(&run.run_id).await.unwrap();
            eprintln!(
                "native failed run={} workflow={} steps={:?} failure={failures:?}",
                run.run_id,
                run.workflow_name,
                steps
                    .iter()
                    .map(|step| (&step.step_name, step.status, step.attempt))
                    .collect::<Vec<_>>()
            );
        }
        assert!(
            !runs
                .iter()
                .any(|run| run.status == adam_workflow::RunStatus::Failed),
            "native workflow failed; exact failure metadata is recorded above"
        );
    }
    pub async fn assert_pending(&self, id: &str) {
        assert!(
            !self
                .engine
                .get_run(id)
                .status()
                .await
                .unwrap()
                .is_terminal(),
            "actual parent must still await child"
        );
    }
    pub async fn release(&self, observations: &Observations, label: &str, body: Value) {
        let token = observations.gates.lock().unwrap()[label].clone();
        self.engine.resume_hook(&token,json!({"method":"POST","url":"https://fixture.invalid/release","body":serde_json::to_string(&body).unwrap()})).await.unwrap();
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "bounded native host coordination outside workflow bodies"
    )]
    pub async fn result(&self, id: &str) -> WorkflowEntryResult {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                self.assert_no_failure().await;
                let run = self.engine.store().get_run(id).await.unwrap();
                if run.status.is_terminal() {
                    assert_eq!(run.status, adam_workflow::RunStatus::Completed);
                    return serde_json::from_value(run.output.unwrap()).unwrap();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("actual parent final settlement")
    }
    pub async fn called(&self, id: &str) -> Vec<Value> {
        self.runtime
            .get_event_snapshot(id, Default::default())
            .await
            .unwrap()
            .filter_map(|event| async move {
                let event = event.unwrap();
                (event.event_type() == "subagent.called")
                    .then(|| serde_json::to_value(event).unwrap()["data"].clone())
            })
            .collect()
            .await
    }
    pub async fn close(self) {
        self.worker.shutdown().await;
        drop(self.runtime);
        drop(self.engine);
        self.store.pool().close().await;
    }
}
