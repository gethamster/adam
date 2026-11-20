//! Pauses only Engine A's renewal so its actual step can race an expired lease.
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
            if matches!(
                &request.data,
                EventData::StepStarted {
                    attempt: Some(2),
                    ..
                }
            ) {
                if let Some(start) = &self.replacement_start {
                    start.stop().await;
                }
            }
            let is_old_outcome = owner.step.as_ref().is_some_and(|step| step.attempt == 1)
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
            {
                if let Some(pause) = &self.queued_write {
                    pause.stop().await;
                }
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
