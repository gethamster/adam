//! Native store barriers for acquisition and initial-hook delivery races.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use adam_workflow::WorldError;
use adam_workflow::model::*;
use adam_workflow::store::*;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use tokio::sync::{Notify, Semaphore, broadcast};

pub(super) struct Pause {
    pub entered: Notify,
    release: Semaphore,
}

impl Default for Pause {
    fn default() -> Self {
        Self {
            entered: Notify::new(),
            release: Semaphore::new(0),
        }
    }
}

impl Pause {
    pub async fn stop(&self) {
        self.entered.notify_one();
        self.release.acquire().await.unwrap().forget();
    }

    pub fn release(&self) {
        self.release.add_permits(1);
    }
}

pub(super) struct GatedStore {
    pub inner: SharedStore,
    pub renewal: Option<Arc<Pause>>,
    pub replacement_start: Option<Arc<Pause>>,
    pub initial_start: Option<Arc<Pause>>,
    pub queued_write: Option<Arc<Pause>>,
    pub old_outcome_rejected: Notify,
}

macro_rules! ordinary_operations {
    () => {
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

        fn stream_close<'a>(
            &'a self,
            run_id: &'a str,
            name: &'a str,
        ) -> BoxFuture<'a, StoreResult<()>> {
            self.inner.stream_close(run_id, name)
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
    };
}

impl WorldStore for GatedStore {
    ordinary_operations!();

    fn create_event_owned<'a>(
        &'a self,
        run_id: &'a str,
        request: CreateEvent,
        params: CreateEventParams,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async move {
            if matches!(&request.data, EventData::RunStarted {})
                && let Some(start) = &self.initial_start
            {
                eprintln!("INITIAL_HOOK_START_APPEND_CURSOR={:?}", params.event_count);
                start.stop().await;
            }
            if matches!(
                &request.data,
                EventData::StepStarted {
                    attempt: Some(2),
                    ..
                }
            ) && let Some(start) = &self.replacement_start
            {
                start.stop().await;
            }
            let is_old_outcome = self.renewal.is_some()
                && owner.step.as_ref().is_some_and(|step| step.attempt == 1)
                && matches!(
                    &request.data,
                    EventData::StepCompleted { .. }
                        | EventData::StepRetrying { .. }
                        | EventData::StepFailed { .. }
                );
            let result = self
                .inner
                .create_event_owned(run_id, request, params, owner)
                .await;
            if is_old_outcome {
                assert!(
                    matches!(&result, Err(WorldError::ExecutionOwnershipLost)),
                    "old actual body outcome must lose ownership: {result:?}"
                );
                self.old_outcome_rejected.notify_one();
            }
            result
        })
    }

    fn stream_write_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        Box::pin(async move {
            if chunks
                .iter()
                .any(|chunk| chunk.as_ref() == b"queued-before-expiry")
                && let Some(pause) = &self.queued_write
            {
                pause.stop().await;
            }
            self.inner
                .stream_write_owned(run_id, name, chunks, owner)
                .await
        })
    }

    fn stream_close_owned<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<()>> {
        self.inner.stream_close_owned(run_id, name, owner)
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
            if let Some(renewal) = &self.renewal {
                renewal.stop().await;
            }
            self.inner
                .renew_lease(run_id, worker_id, generation, now, lease_ms)
                .await
        })
    }
}

/// Intentionally relies on WorldStore's default guarded-mutation refusal.
pub(super) struct UnfencedStore {
    pub inner: SharedStore,
}

impl WorldStore for UnfencedStore {
    ordinary_operations!();

    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>> {
        self.inner
            .renew_lease(run_id, worker_id, generation, now, lease_ms)
    }
}

#[tokio::test]
async fn initial_hook_delivery_between_snapshot_and_run_started_is_not_skipped() {
    use super::{bounded, clock, config};
    use adam_workflow::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let directory = tempfile::tempdir().unwrap();
    let clock = clock();
    let stores: Vec<SharedStore> = vec![
        Arc::new(MemoryStore::with_clock(clock.clone())),
        Arc::new(
            SqliteStore::open(directory.path().join("initial-hook.sqlite"))
                .await
                .unwrap()
                .with_clock(clock.clone()),
        ),
    ];
    for database in stores {
        let start = Arc::new(Pause::default());
        let store = Arc::new(GatedStore {
            inner: database.clone(),
            renewal: None,
            replacement_start: None,
            initial_start: Some(start.clone()),
            queued_write: None,
            old_outcome_rejected: Notify::new(),
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let registry = WorkflowRegistry::new();
        registry.register_fn("initial-hook-race", {
            let calls = calls.clone();
            move |ctx, _| {
                let calls = calls.clone();
                Box::pin(async move {
                    let hook = ctx.adopt_start_hook("actual-inbox", HookPurpose::SessionInbox)?;
                    let receipt = hook.next_received().await?;
                    ctx.step("effect", receipt.payload().clone(), move |_, input| {
                        let calls = calls.clone();
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            Ok(input)
                        }
                    }).await?;
                    Ok(json!({"eventId":receipt.event_id(),"original":receipt.hook_metadata(),"payload":receipt.payload()}))
                })
            }
        });
        let engine = Engine::with_clock(store, registry, config(), clock.clone());
        let run = engine
            .start(
                "initial-hook-race",
                json!(null),
                StartOptions {
                    start_hook: Some(StartHook {
                        token: "actual-inbox".into(),
                        purpose: HookPurpose::SessionInbox,
                        metadata: Some(json!({"original":"alice"})),
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let running = tokio::spawn({
            let engine = engine.clone();
            let id = run.run_id().to_owned();
            async move { engine.execute_once(&id).await }
        });
        bounded(start.entered.notified()).await;
        let before = load_all_events(database.as_ref(), run.run_id())
            .await
            .unwrap();
        assert_eq!(before.last().unwrap().slot, 2);
        let payload = json!({"message":"real warmup","receiptId":"forged"});
        let receipt = engine
            .resume_hook_by_id_for_purpose(
                run.run_id(),
                &start_hook_id(run.run_id()),
                "actual-inbox",
                payload.clone(),
                HookPurpose::SessionInbox,
            )
            .await
            .unwrap();
        assert_eq!(receipt.event.slot, 3);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        start.release();
        assert_eq!(
            bounded(running).await.unwrap().unwrap(),
            ExecutionOutcome::Terminal(RunStatus::Completed)
        );
        let output = run.return_value().await.unwrap();
        assert_eq!(output["eventId"], receipt.event.event_id);
        assert_eq!(output["original"], json!({"original":"alice"}));
        assert_eq!(output["payload"], payload);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let events = load_all_events(database.as_ref(), run.run_id())
            .await
            .unwrap();
        assert_eq!(
            events
                .iter()
                .find(|e| matches!(e.data, EventData::RunStarted {}))
                .unwrap()
                .slot,
            4
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e.data, EventData::HookReceived { .. }))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e.data, EventData::StepCompleted { .. }))
                .count(),
            1
        );
        engine.execute_once(run.run_id()).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            load_all_events(database.as_ref(), run.run_id())
                .await
                .unwrap(),
            events
        );
    }
}
