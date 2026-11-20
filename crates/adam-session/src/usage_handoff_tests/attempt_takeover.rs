//! Real paid Finish and two Engine acquisitions racing one private SQLite handoff append.
use super::*;
use adam_harness::types::{HarnessToolMap, SessionAgent, StepInput};
use adam_harness::{ToolLoopHarness, ToolLoopHarnessConfig};
use adam_model::{FinishReason, LanguageModel, ModelRequest, ModelStream, ModelStreamPart};
use adam_protocol::{RunMode, UserContent};
use adam_workflow::clock::ManualClock;
use adam_workflow::model::*;
use adam_workflow::store::*;
use adam_workflow::{ExecutionOutcome, SqliteStore};
use bytes::Bytes;
use chrono::{DateTime, TimeZone, Utc};
use futures::future::BoxFuture;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore, broadcast};

struct Gate {
    entered: Notify,
    release: Semaphore,
}
impl Gate {
    fn new() -> Self {
        Self {
            entered: Notify::new(),
            release: Semaphore::new(0),
        }
    }
    async fn stop_here(&self) {
        self.entered.notify_one();
        self.release.acquire().await.unwrap().forget();
    }
    fn open(&self) {
        self.release.add_permits(1);
    }
}

struct HandoffGateStore {
    inner: SharedStore,
    append: Gate,
    renew: Gate,
    append_selected: AtomicBool,
    renew_selected: AtomicBool,
    opening: parking_lot::Mutex<Option<ExecutionOwner>>,
}
impl HandoffGateStore {
    fn new(inner: SharedStore) -> Arc<Self> {
        Arc::new(Self {
            inner,
            append: Gate::new(),
            renew: Gate::new(),
            append_selected: AtomicBool::new(false),
            renew_selected: AtomicBool::new(false),
            opening: parking_lot::Mutex::new(None),
        })
    }
}

impl WorldStore for HandoffGateStore {
    fn supports_atomic_start_hook(&self) -> bool {
        self.inner.supports_atomic_start_hook()
    }

    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        self.inner.create_event(run_id, request, params)
    }
    fn create_event_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: CreateEvent,
        params: CreateEventParams,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        self.inner
            .create_event_owned(run_id, request, params, owner)
    }
    fn list_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>> {
        self.inner.list_events(run_id, after_slot, limit)
    }
    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        self.inner.get_run(run_id)
    }
    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<adam_workflow::WorkflowRunMetadata>> {
        self.inner.get_run_metadata(run_id)
    }
    fn list_runs<'a>(
        &'a self,
        params: ListRunsParams,
    ) -> BoxFuture<'a, StoreResult<Page<WorkflowRun>>> {
        self.inner.list_runs(params)
    }
    fn wait_for_terminal_status<'a>(
        &'a self,
        run_id: &'a str,
        timeout: Duration,
    ) -> BoxFuture<'a, StoreResult<WorkflowRun>> {
        self.inner.wait_for_terminal_status(run_id, timeout)
    }
    fn set_attributes<'a>(
        &'a self,
        run_id: &'a str,
        changes: Vec<AttributeChange>,
        allow_reserved: bool,
    ) -> BoxFuture<'a, StoreResult<BTreeMap<String, String>>> {
        self.inner.set_attributes(run_id, changes, allow_reserved)
    }
    fn get_step<'a>(
        &'a self,
        run_id: &'a str,
        step_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Step>> {
        self.inner.get_step(run_id, step_id)
    }
    fn list_steps<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Step>>> {
        self.inner.list_steps(run_id)
    }
    fn get_hook<'a>(&'a self, hook_id: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        self.inner.get_hook(hook_id)
    }
    fn get_hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, StoreResult<Hook>> {
        self.inner.get_hook_by_token(token)
    }
    fn list_hooks<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Hook>>> {
        self.inner.list_hooks(run_id)
    }
    fn list_waits<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Wait>>> {
        self.inner.list_waits(run_id)
    }
    fn stream_write<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        self.inner.stream_write(run_id, name, chunks)
    }
    fn stream_write_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        Box::pin(async move {
            if name.starts_with(NAMESPACE)
                && owner.step.as_ref().is_some_and(|step| step.attempt == 1)
                && !self.append_selected.swap(true, Ordering::SeqCst)
            {
                // This is the actual UsageHandoff append, after its ensure_current read.
                *self.opening.lock() = Some(owner.clone());
                self.append.stop_here().await;
            }
            self.inner
                .stream_write_owned(run_id, name, chunks, owner)
                .await
        })
    }
    fn stream_close<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.stream_close(run_id, name)
    }
    fn stream_close_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.stream_close_owned(run_id, name, owner)
    }
    fn stream_info<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<StreamInfo>> {
        self.inner.stream_info(run_id, name)
    }
    fn stream_chunks<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        start_index: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<StreamChunks>> {
        self.inner.stream_chunks(run_id, name, start_index, limit)
    }
    fn list_streams<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        self.inner.list_streams(run_id)
    }
    fn claim_due_runs<'a>(
        &'a self,
        worker_id: &'a str,
        deployment_id: Option<&'a str>,
        now: DateTime<Utc>,
        lease_ms: i64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<RunLease>>> {
        self.inner
            .claim_due_runs(worker_id, deployment_id, now, lease_ms, limit)
    }
    fn claim_run<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<Option<RunLease>>> {
        self.inner.claim_run(run_id, worker_id, now, lease_ms)
    }
    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        Box::pin(async move {
            if !self.renew_selected.swap(true, Ordering::SeqCst) {
                // Keep the real old executor resident until its step's in-flight append returns.
                self.renew.stop_here().await;
            }
            self.inner
                .renew_lease(run_id, worker_id, generation, now, lease_ms)
                .await
        })
    }
    fn release_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        wake_at: Option<DateTime<Utc>>,
        seen_event_count: u64,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner
            .release_lease(run_id, worker_id, generation, wake_at, seen_event_count)
    }
    fn wake_run<'a>(
        &'a self,
        run_id: &'a str,
        at: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.wake_run(run_id, at)
    }
    fn purge_run<'a>(
        &'a self,
        run_id: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.purge_run(run_id, now)
    }
    fn list_retention_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>> {
        self.inner.list_retention_due(now, limit)
    }
    fn subscribe(&self) -> broadcast::Receiver<StoreNotice> {
        self.inner.subscribe()
    }
}

struct PaidModel {
    calls: AtomicUsize,
}
impl LanguageModel for PaidModel {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "paid-handoff-takeover"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        _request: ModelRequest,
    ) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            let parts = vec![
                ModelStreamPart::TextStart {
                    id: "reply".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::TextDelta {
                    id: "reply".into(),
                    delta: "Observed paid answer.".into(),
                },
                ModelStreamPart::TextEnd {
                    id: "reply".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::Finish {
                    finish_reason: FinishReason::Stop,
                    usage: adam_model::ModelUsage {
                        input_tokens: 100,
                        output_tokens: 10,
                        ..Default::default()
                    },
                    provider_metadata: Some(
                        serde_json::json!({"gateway":{"cost":0.25}})
                            .as_object()
                            .unwrap()
                            .clone(),
                    ),
                },
            ];
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

async fn observe_paid_finish(handoff: &UsageHandoff, model: Arc<PaidModel>, session_id: &str) {
    let actor: adam_protocol::SessionAuthContext = serde_json::from_value(serde_json::json!({
        "attributes":{}, "authenticator":"fixture", "principalId":"alice", "principalType":"user"
    }))
    .unwrap();
    let mut context = adam_context::ContextContainer::new();
    context.set(&adam_context::keys::AUTH_KEY, Some(actor.clone()));
    context.set(&adam_context::keys::SESSION_ID_KEY, session_id.into());
    context.set_virtual_context(
        &adam_context::keys::SESSION_KEY,
        adam_context::keys::Session {
            auth: adam_protocol::SessionAuth {
                current: Some(actor.clone()),
                initiator: Some(actor),
            },
            parent: None,
            session_id: session_id.into(),
            turn: adam_protocol::SessionTurn {
                id: "opening".into(),
                sequence: 0,
            },
        },
    );
    let session = HarnessSession {
        session_id: session_id.into(),
        continuation_token: format!("http:{session_id}"),
        agent: SessionAgent {
            model_reference: Some(adam_context::keys::RuntimeModelReference {
                model: adam_compiler::manifest::CompiledRuntimeModelReference {
                    id: "paid-handoff-takeover".into(),
                    routing: adam_definitions::ModelRouting::External {
                        provider: "fixture".into(),
                    },
                    context_window_tokens: Some(200_000),
                    max_output_tokens: None,
                    provider_options: None,
                    prompt_cache_ttl: None,
                    source: None,
                },
                reasoning: None,
            }),
            ..Default::default()
        },
        ..Default::default()
    };
    let shared = model as adam_model::SharedModel;
    let config = ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        HarnessToolMap::new(),
        Arc::new(move |_, _| {
            let model = shared.clone();
            Box::pin(async move { Ok(model) })
        }),
    );
    let result = adam_context::scoped(
        adam_context::share(context),
        handoff
            .capture()
            .scope(ToolLoopHarness::new(config).run_step(
                session,
                Some(StepInput {
                    message: Some(UserContent::text("original paid input")),
                    ..Default::default()
                }),
            )),
    )
    .await
    .unwrap();
    assert!(result.next.is_park());
    let snapshot = handoff.capture().snapshot();
    assert_eq!(snapshot.reserved, 1);
    assert_eq!(snapshot.observations.len(), 1);
    assert_eq!(snapshot.observations[0].delta.input_tokens, Some(100));
    assert_eq!(snapshot.observations[0].delta.output_tokens, Some(10));
    assert_eq!(snapshot.observations[0].delta.cost_usd, Some(0.25));
}

struct Facts {
    replacement: Gate,
    old_refused: Notify,
    blocked_before_paid_call: AtomicUsize,
}
impl Facts {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            replacement: Gate::new(),
            old_refused: Notify::new(),
            blocked_before_paid_call: AtomicUsize::new(0),
        })
    }
}

fn registry(model: Arc<PaidModel>, facts: Arc<Facts>) -> WorkflowRegistry {
    let registry = WorkflowRegistry::new();
    registry.register_fn("workflow//handoff//takeover", move |ctx, input| {
        let model = model.clone();
        let facts = facts.clone();
        Box::pin(async move {
            let workflow = ctx.clone();
            ctx.step("turnStep", input, move |step, input| {
                let workflow = workflow.clone();
                let model = model.clone();
                let facts = facts.clone();
                Box::pin(async move {
                    assert_eq!(
                        input,
                        serde_json::json!({"original":"paid input","auth":{"principal":"alice"}})
                    );
                    if step.attempt == 1 {
                        let handoff = UsageHandoff::open(&workflow, &step, &input, &step.run_id)
                            .await
                            .unwrap();
                        observe_paid_finish(&handoff, model, &step.run_id).await;
                        let error = handoff.persist_failure().await.unwrap_err();
                        assert!(adam_workflow::error::is_execution_ownership_lost(&error));
                        facts.old_refused.notify_one();
                        return Err(adam_workflow::StepError::OwnershipLost);
                    }
                    assert_eq!(
                        step.attempt, 2,
                        "only one actual replacement step is admitted"
                    );
                    let error = match UsageHandoff::open(&workflow, &step, &input, &step.run_id)
                        .await
                    {
                        Ok(_) => panic!("missing prior paid observation must block new admission"),
                        Err(error) => error,
                    };
                    assert!(
                        !adam_workflow::error::is_execution_ownership_lost(&error),
                        "replacement owns the step, but lacks the complete prior receipt"
                    );
                    facts
                        .blocked_before_paid_call
                        .fetch_add(1, Ordering::SeqCst);
                    facts.replacement.stop_here().await;
                    // This result reports refusal; no new provider call or zero-usage receipt is invented.
                    Ok(serde_json::json!("blocked: unverified prior paid receipt"))
                })
            })
            .await
        })
    });
    registry
}

#[tokio::test]
#[allow(clippy::disallowed_methods)]
async fn paid_handoff_fences_a_guarded_append_after_its_current_step_check_on_sqlite_takeover() {
    use futures::FutureExt;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("handoff.sqlite");
    let clock = Arc::new(ManualClock::new(
        Utc.with_ymd_and_hms(2026, 11, 20, 0, 0, 0).unwrap(),
    ));
    let first = Arc::new(
        SqliteStore::open(&path)
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    let second = Arc::new(
        SqliteStore::open(&path)
            .await
            .unwrap()
            .with_clock(clock.clone()),
    );
    let stalled = HandoffGateStore::new(first.clone());
    let model = Arc::new(PaidModel {
        calls: AtomicUsize::new(0),
    });
    let facts = Facts::new();
    let config = EngineConfig {
        lease_ms: 300,
        step_retry_delay: Duration::from_millis(1),
        ..EngineConfig::for_deployment("handoff-takeover")
    };
    let opening = Engine::with_clock(
        stalled.clone(),
        registry(model.clone(), facts.clone()),
        config.clone(),
        clock.clone(),
    );
    let replacement = Engine::with_clock(
        second.clone(),
        registry(model.clone(), facts.clone()),
        config.clone(),
        clock.clone(),
    );
    let run = opening
        .start(
            "workflow//handoff//takeover",
            serde_json::json!({"original":"paid input","auth":{"principal":"alice"}}),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let run_id = run.run_id().to_owned();
    let mut tasks = tokio::task::JoinSet::new();
    let checked = std::panic::AssertUnwindSafe(async {
        let engine = opening.clone();
        let id = run_id.clone();
        tasks.spawn(async move { ("opening", engine.drive(&id).await) });
        stalled.append.entered.notified().await;
        // The stream request has passed ensure_current and is stopped before the atomic append.
        let old = stalled.opening.lock().clone().unwrap();
        let old_step = old.step.as_ref().unwrap();
        let before = first.get_step(&run_id, &old_step.step_id).await.unwrap();
        assert_eq!(before.attempt, 1);
        assert_eq!(before.status, StepStatus::Running);
        assert_eq!(model.calls.load(Ordering::SeqCst), 1);
        stalled.renew.entered.notified().await;
        clock.advance(chrono::Duration::milliseconds(config.lease_ms + 1));
        let engine = replacement.clone();
        let id = run_id.clone();
        tasks.spawn(async move { ("replacement", engine.drive(&id).await) });
        facts.replacement.entered.notified().await;
        let current = second.get_step(&run_id, &old_step.step_id).await.unwrap();
        assert_eq!(current.attempt, 2);
        assert_eq!(current.status, StepStatus::Running);
        assert_eq!(facts.blocked_before_paid_call.load(Ordering::SeqCst), 1);
        let namespace = format!("{NAMESPACE}.{}", old_step.step_id);
        assert_eq!(
            first
                .stream_info(&run_id, &namespace)
                .await
                .unwrap()
                .tail_index,
            -1
        );
        stalled.append.open();
        facts.old_refused.notified().await;
        assert_eq!(
            first
                .stream_info(&run_id, &namespace)
                .await
                .unwrap()
                .tail_index,
            -1,
            "a stale, completely observed paid record cannot enter the replacement's journal"
        );
        assert_eq!(
            second.get_step(&run_id, &old_step.step_id).await.unwrap(),
            current,
            "old append refusal does not settle the replacement attempt"
        );
        stalled.renew.open();
        let (owner, result) = tasks.join_next().await.unwrap().unwrap();
        assert_eq!(owner, "opening");
        assert_eq!(result.unwrap(), ExecutionOutcome::LeaseLost);
        facts.replacement.open();
        let (owner, result) = tasks.join_next().await.unwrap().unwrap();
        assert_eq!(owner, "replacement");
        assert_eq!(
            result.unwrap(),
            ExecutionOutcome::Terminal(RunStatus::Completed)
        );
        assert_eq!(
            run.return_value().await.unwrap(),
            "blocked: unverified prior paid receipt"
        );
        assert_eq!(
            model.calls.load(Ordering::SeqCst),
            1,
            "missing usage never grants another paid call"
        );
        let events = load_all_events(second.as_ref(), &run_id).await.unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.data, EventData::StepStarted { .. }))
                .count(),
            2
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event.data, EventData::StepCompleted { .. }))
                .count(),
            1
        );
        assert!(!events.iter().any(|event| matches!(
            event.data,
            EventData::StepRetrying { .. }
                | EventData::StepFailed { .. }
                | EventData::RunFailed { .. }
        )));
        first.pool().close().await;
        second.pool().close().await;
        let reopened = Arc::new(
            SqliteStore::open(&path)
                .await
                .unwrap()
                .with_clock(clock.clone()),
        );
        let replay = Engine::with_clock(
            reopened.clone(),
            registry(model.clone(), facts.clone()),
            config,
            clock,
        );
        let outcome = replay.drive(&run_id).await.unwrap();
        assert_eq!(outcome, ExecutionOutcome::Terminal(RunStatus::Completed));
        assert_eq!(
            load_all_events(reopened.as_ref(), &run_id).await.unwrap(),
            events
        );
        assert_eq!(
            reopened
                .stream_info(&run_id, &namespace)
                .await
                .unwrap()
                .tail_index,
            -1
        );
        assert_eq!(model.calls.load(Ordering::SeqCst), 1);
        assert_eq!(facts.blocked_before_paid_call.load(Ordering::SeqCst), 1);
        reopened.pool().close().await;
    });
    let result = tokio::time::timeout(Duration::from_secs(10), checked.catch_unwind()).await;
    tasks.shutdown().await;
    first.pool().close().await;
    second.pool().close().await;
    if let Err(panic) = result.expect("bounded two-Engine handoff takeover") {
        std::panic::resume_unwind(panic);
    }
}
