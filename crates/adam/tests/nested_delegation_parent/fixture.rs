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
        Self::open_inner(path, model, callback_origin, child_timeout, true).await
    }
    pub async fn open_peer(path: &Path, model: MockModel) -> Self {
        Self::open_inner(path, model, None, None, false).await
    }
    async fn open_inner(
        path: &Path,
        model: MockModel,
        callback_origin: Option<&str>,
        child_timeout: Option<i64>,
        install_tier: bool,
    ) -> Self {
        adam_session::node_step::install_default_model_resolver(Arc::new(Resolver(model)));
        let clock = Arc::new(adam_workflow::SystemClock);
        let store = Arc::new(
            SqliteStore::open(path)
                .await
                .unwrap()
                .with_clock(clock.clone()),
        );
        let registry = WorkflowRegistry::new();
        register_session_workflows(&registry);
        let engine = Engine::with_clock(
            store.clone(),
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
        .expect("real authored body must reach its durable gate");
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
