//! The durable store contract (`WorldStore`): the event log, materialized entities, streams,
//! run leases and wake scheduling, plus in-process change notifications.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use tokio::sync::broadcast;

use crate::error::WorldError;
use crate::model::*;

pub type StoreResult<T> = Result<T, WorldError>;

/// Filters for [`WorldStore::list_runs`].
#[derive(Clone, Debug, Default)]
pub struct ListRunsParams {
    pub workflow_name: Option<String>,
    pub status: Option<RunStatus>,
    pub deployment_id: Option<String>,
    pub limit: usize,
    /// Continue after this run id (newest-first ordering).
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct Page<T> {
    pub data: Vec<T>,
    pub cursor: Option<String>,
    pub has_more: bool,
}

/// A run claimed by a worker for execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunLease {
    pub run_id: String,
    pub worker_id: String,
    /// Stable for one acquisition, including renewals and live same-worker reentry.
    pub generation: String,
    pub expires_at: DateTime<Utc>,
}

/// Captured native authority for an executor or one exact step attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionOwner {
    pub lease: RunLease,
    pub step: Option<StepAttempt>,
}

/// The materialized step attempt an owned mutation must still belong to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepAttempt {
    pub step_id: String,
    pub attempt: u32,
}

impl ExecutionOwner {
    pub(crate) fn validate_step(
        &self,
        step: Option<&Step>,
        request: Option<&CreateEvent>,
    ) -> StoreResult<()> {
        let lifecycle = request.is_some_and(|request| {
            matches!(
                request.data,
                EventData::StepStarted { .. }
                    | EventData::StepCompleted { .. }
                    | EventData::StepRetrying { .. }
                    | EventData::StepFailed { .. }
            )
        });
        let Some(owner) = &self.step else {
            return if lifecycle {
                Err(WorldError::ExecutionOwnershipLost)
            } else {
                Ok(())
            };
        };
        let native = step.ok_or(WorldError::ExecutionOwnershipLost)?;
        if owner.attempt == 0 || owner.step_id.is_empty() || native.step_id != owner.step_id {
            return Err(WorldError::ExecutionOwnershipLost);
        }
        if let Some(request) = request {
            if lifecycle && request.correlation_id.as_deref() != Some(owner.step_id.as_str()) {
                return Err(WorldError::ExecutionOwnershipLost);
            }
            if let EventData::StepStarted { attempt, .. } = &request.data {
                return if *attempt == Some(owner.attempt)
                    && !native.status.is_terminal()
                    && native.attempt.checked_add(1) == Some(owner.attempt)
                {
                    Ok(())
                } else {
                    Err(WorldError::ExecutionOwnershipLost)
                };
            }
        }
        if native.status == StepStatus::Running && native.attempt == owner.attempt {
            Ok(())
        } else {
            Err(WorldError::ExecutionOwnershipLost)
        }
    }
}

/// Something changed in the store; listeners refresh from the log rather than trusting payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreNotice {
    /// A new event landed at `slot` for `run_id`.
    RunEvent {
        run_id: String,
        slot: u64,
        event_type: EventType,
    },
    /// A run became claimable (created, woken by an external event, or its lease was released).
    RunDue {
        run_id: String,
    },
    /// A chunk landed on a stream.
    StreamChunk {
        run_id: String,
        name: String,
        index: u64,
    },
    StreamClosed {
        run_id: String,
        name: String,
    },
}

/// Storage for the engine. Implementations must make every method atomic per call: a lost race
/// leaves nothing behind.
pub trait WorldStore: Send + Sync + 'static {
    /// Whether run creation can commit its initial address in the same atomic write.
    /// Unknown stores must refuse claimed starts; two independent writes are not equivalent.
    fn supports_atomic_start_hook(&self) -> bool {
        false
    }

    // ----- events -----------------------------------------------------------------------------

    /// Appends one event. `run_id` is `None` only for `run_created` (the store mints or accepts
    /// `params.run_id`). Slots are dense and allocated at commit; a stale `event_count` never
    /// rejects the write, the skipped events come back on the result.
    /// Native stores also purge explicit [`RunRetention::Zero`] payloads atomically with a
    /// terminal append. The engine retains an idempotent purge fallback for other stores.
    fn create_event<'a>(
        &'a self,
        run_id: Option<&'a str>,
        request: CreateEvent,
        params: CreateEventParams,
    ) -> BoxFuture<'a, StoreResult<EventResult>>;

    /// Atomically appends only while the captured native execution owner is current.
    /// A custom store must implement this atomically; separate reads and writes are insufficient.
    fn create_event_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _request: CreateEvent,
        _params: CreateEventParams,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<EventResult>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }

    /// Events with slot greater than `after_slot`, in slot order, at most `limit`.
    fn list_events<'a>(
        &'a self,
        run_id: &'a str,
        after_slot: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<Event>>>;

    // ----- runs -------------------------------------------------------------------------------

    fn get_run<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<WorkflowRun>>;

    /// Reads ownership/expiry metadata without resolving payloads. Native stores include expired
    /// tombstones; custom stores may override this compatible default to do the same.
    fn get_run_metadata<'a>(
        &'a self,
        run_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<WorkflowRunMetadata>> {
        Box::pin(async move { self.get_run(run_id).await.map(WorkflowRunMetadata::from) })
    }

    fn list_runs<'a>(
        &'a self,
        params: ListRunsParams,
    ) -> BoxFuture<'a, StoreResult<Page<WorkflowRun>>>;

    /// Resolves as soon as the run is terminal, or after `timeout` with the latest snapshot.
    fn wait_for_terminal_status<'a>(
        &'a self,
        run_id: &'a str,
        timeout: std::time::Duration,
    ) -> BoxFuture<'a, StoreResult<WorkflowRun>>;

    /// Merges attribute changes onto the run and returns the post-merge snapshot.
    fn set_attributes<'a>(
        &'a self,
        run_id: &'a str,
        changes: Vec<AttributeChange>,
        allow_reserved: bool,
    ) -> BoxFuture<'a, StoreResult<BTreeMap<String, String>>>;

    // ----- steps, hooks, waits ----------------------------------------------------------------

    fn get_step<'a>(
        &'a self,
        run_id: &'a str,
        step_id: &'a str,
    ) -> BoxFuture<'a, StoreResult<Step>>;
    fn list_steps<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Step>>>;

    /// A hook by id, including hooks kept readable by retention after their run ended.
    fn get_hook<'a>(&'a self, hook_id: &'a str) -> BoxFuture<'a, StoreResult<Hook>>;
    /// The hook that currently owns `token`. Hooks of terminal runs are gone unless retained.
    fn get_hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, StoreResult<Hook>>;
    fn list_hooks<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Hook>>>;
    fn list_waits<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<Wait>>>;

    // ----- streams ----------------------------------------------------------------------------

    /// Appends chunks to a named stream of a run; returns the index of the first appended chunk.
    fn stream_write<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        chunks: Vec<Bytes>,
    ) -> BoxFuture<'a, StoreResult<u64>>;
    fn stream_close<'a>(&'a self, run_id: &'a str, name: &'a str)
    -> BoxFuture<'a, StoreResult<()>>;
    /// The owned equivalent of stream_write, validated in the append transaction.
    fn stream_write_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _name: &'a str,
        _chunks: Vec<Bytes>,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<u64>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    /// The owned equivalent of stream_close, validated in the close transaction.
    fn stream_close_owned<'a>(
        &'a self,
        _run_id: &'a str,
        _name: &'a str,
        _owner: &'a ExecutionOwner,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async { Err(WorldError::ExecutionFencingUnsupported) })
    }
    fn stream_info<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
    ) -> BoxFuture<'a, StoreResult<StreamInfo>>;
    /// Chunks from `start_index` (absolute, 0-based), at most `limit`.
    fn stream_chunks<'a>(
        &'a self,
        run_id: &'a str,
        name: &'a str,
        start_index: u64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<StreamChunks>>;
    fn list_streams<'a>(&'a self, run_id: &'a str) -> BoxFuture<'a, StoreResult<Vec<String>>>;

    // ----- scheduling -------------------------------------------------------------------------

    /// Claims runs that are due: not terminal, no live lease, and either woken (`wake_at <=
    /// now`) or abandoned by a worker whose lease lapsed. Optionally restricted to one
    /// deployment. The claim holds until `now + lease_ms` and clears the wake time: the worker
    /// now owns scheduling until it releases the run.
    fn claim_due_runs<'a>(
        &'a self,
        worker_id: &'a str,
        deployment_id: Option<&'a str>,
        now: DateTime<Utc>,
        lease_ms: i64,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<RunLease>>>;
    /// Claims one specific run regardless of its wake time (inline execution); `None` when it
    /// is terminal or another worker holds a live lease.
    fn claim_run<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<Option<RunLease>>>;
    /// Extends a lease; `false` when the worker no longer holds it.
    fn renew_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        now: DateTime<Utc>,
        lease_ms: i64,
    ) -> BoxFuture<'a, StoreResult<bool>>;
    /// Releases a lease and schedules the next wake (`None` parks the run until an event wakes
    /// it). `seen_event_count` is the log length the worker processed: when more events landed
    /// since, the run is woken immediately instead, so a delivery racing the release is never lost.
    fn release_lease<'a>(
        &'a self,
        run_id: &'a str,
        worker_id: &'a str,
        generation: &'a str,
        wake_at: Option<DateTime<Utc>>,
        seen_event_count: u64,
    ) -> BoxFuture<'a, StoreResult<()>>;
    /// Schedules a wake no later than `at` (earlier wakes win).
    fn wake_run<'a>(&'a self, run_id: &'a str, at: DateTime<Utc>)
    -> BoxFuture<'a, StoreResult<()>>;

    // ----- maintenance ------------------------------------------------------------------------

    /// Deletes a run's log, steps, hooks, waits and streams, keeping an expired run record.
    fn purge_run<'a>(
        &'a self,
        run_id: &'a str,
        now: DateTime<Utc>,
    ) -> BoxFuture<'a, StoreResult<()>>;

    /// Ids of terminal runs whose `retention_expires_at` is at or before `now` and that have not
    /// been purged yet (oldest-due first, at most `limit`). Drives the retention sweeper
    /// ([`crate::Engine::sweep_once`]); zero-retention runs are purged synchronously at
    /// completion and never appear here.
    fn list_retention_due<'a>(
        &'a self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> BoxFuture<'a, StoreResult<Vec<String>>>;

    /// Change notifications for this process.
    fn subscribe(&self) -> broadcast::Receiver<StoreNotice>;
}

pub type SharedStore = Arc<dyn WorldStore>;

/// Loads a run's whole log in slot order.
pub async fn load_all_events(store: &dyn WorldStore, run_id: &str) -> StoreResult<Vec<Event>> {
    let mut events = Vec::new();
    let mut after = 0;
    loop {
        let page = store.list_events(run_id, after, 500).await?;
        if page.is_empty() {
            return Ok(events);
        }
        after = page.last().map(|event| event.slot).unwrap_or(after);
        events.extend(page);
    }
}
