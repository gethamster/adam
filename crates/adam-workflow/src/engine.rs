//! The engine facade: starting runs, run handles, hooks, and attribute writes (`@workflow/core`
//! runtime surface: `start`, `getRun`, `cancelRun`, `getHookByToken`, `resumeHook`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tracing::Instrument;

use crate::clock::{SharedClock, SystemClock};
use crate::error::{WorkflowError, WorldError};
use crate::executor::{ExecutionOutcome, execute_run};
use crate::ids::{create_run_id, create_worker_id};
use crate::model::*;
use crate::registry::WorkflowRegistry;
use crate::store::SharedStore;
use crate::streams::{RunReadable, RunReadableOptions, RunWritable};
use crate::sweeper::{Sweeper, SweeperHandle};
use crate::worker::{Worker, WorkerHandle};

#[cfg(test)]
#[path = "callback_hook_tests.rs"]
mod callback_hook_tests;

struct HookWriteTask {
    handle: tokio::task::JoinHandle<Result<EventResult, WorldError>>,
    armed: bool,
}

impl Drop for HookWriteTask {
    fn drop(&mut self) {
        if self.armed {
            // An abort request cannot prove that a transaction did not already commit.
            self.handle.abort();
        }
    }
}

/// Default for [`EngineConfig::retire_unclaimed_after`]: a day.
pub const DEFAULT_RETIRE_UNCLAIMED_AFTER: Duration = Duration::from_secs(24 * 60 * 60);

/// Cancel reason of a run the sweeper ended because no live worker claims its deployment.
pub const DEPLOYMENT_RETIRED: &str = "deployment retired";

/// Engine-wide settings.
#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// The deployment this process executes. Runs are pinned to the deployment that started them.
    pub deployment_id: String,
    /// Claim any run regardless of its deployment id (development, single-binary upgrades).
    pub claim_any_deployment: bool,
    /// Exact older deployments whose workflow and application contracts the operator reviewed
    /// as compatible with this binary. Production defaults to none; run identities are retained.
    pub compatible_deployments: Vec<String>,
    /// How long a run may sit with no live worker claiming its deployment before the sweeper
    /// ends it with [`DEPLOYMENT_RETIRED`]: the run must also be idle that long. `None` keeps
    /// such runs forever. Workers record their claims every [`Self::claims_heartbeat`].
    pub retire_unclaimed_after: Option<Duration>,
    pub lease_ms: i64,
    /// How often the worker looks for due runs when no notification arrives.
    pub poll_interval: Duration,
    /// How long an idle body (only hooks/timers pending) stays resident before parking.
    pub park_after: Duration,
    /// Delay before retrying a step that failed without a `retry_after`.
    pub step_retry_delay: Duration,
    /// Maximum runs one worker executes concurrently.
    pub worker_concurrency: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            deployment_id: "dev:0".into(),
            claim_any_deployment: false,
            compatible_deployments: Vec::new(),
            retire_unclaimed_after: Some(DEFAULT_RETIRE_UNCLAIMED_AFTER),
            lease_ms: 30_000,
            poll_interval: Duration::from_millis(250),
            park_after: Duration::from_secs(30),
            step_retry_delay: Duration::from_millis(100),
            worker_concurrency: 64,
        }
    }
}

impl EngineConfig {
    pub fn for_deployment(deployment_id: impl Into<String>) -> Self {
        Self {
            deployment_id: deployment_id.into(),
            ..Default::default()
        }
    }

    /// The deployment selectors this engine's worker passes to `claim_due_runs`, in rotation
    /// order: its own deployment, then each admitted compatible one. `None` when
    /// `claim_any_deployment` is set: the worker then claims runs of any deployment.
    pub fn claimed_deployments(&self) -> Option<impl Iterator<Item = &str>> {
        (!self.claim_any_deployment).then(|| {
            std::iter::once(self.deployment_id.as_str())
                .chain(self.compatible_deployments.iter().map(String::as_str))
        })
    }

    /// The deployments this engine's worker records as claimed (`None`: every deployment).
    pub fn recorded_claims(&self) -> Option<Vec<String>> {
        self.claimed_deployments()
            .map(|claimed| claimed.map(str::to_string).collect())
    }

    /// How often a worker records its claims: often enough that a live worker is never mistaken
    /// for a gone one within [`Self::retire_unclaimed_after`].
    pub fn claims_heartbeat(&self) -> Duration {
        const MAX: Duration = Duration::from_secs(60);
        self.retire_unclaimed_after.map_or(MAX, |after| {
            (after / 4).clamp(Duration::from_millis(10), MAX)
        })
    }

    /// Whether this engine's worker claims runs pinned to `deployment_id`
    /// ([`Self::claimed_deployments`]).
    pub fn claims_deployment(&self, deployment_id: &str) -> bool {
        match self.claimed_deployments() {
            None => true,
            Some(mut claimed) => claimed.any(|claimed| claimed == deployment_id),
        }
    }
}

/// Options for [`Engine::start`].
#[derive(Clone, Debug, Default)]
pub struct StartOptions {
    /// Deployment to start on; defaults to the engine's own. `"latest"` resolves to the engine's.
    pub deployment_id: Option<String>,
    pub attributes: BTreeMap<String, String>,
    pub allow_reserved_attributes: bool,
    pub retention: Option<RunRetention>,
    /// Client-minted run id (defaults to a fresh `wrun_` ULID).
    pub run_id: Option<String>,
    pub execution_context: Option<JsonValue>,
    /// Optional address admitted atomically with this run.
    pub start_hook: Option<StartHook>,
}

/// The hook `resume_hook` delivered to.
#[derive(Clone, Debug, PartialEq)]
pub struct ResumedHook {
    pub run_id: String,
    pub hook_id: String,
    pub token: String,
    pub metadata: Option<JsonValue>,
    pub event: Event,
}

pub struct Engine {
    store: SharedStore,
    registry: WorkflowRegistry,
    clock: SharedClock,
    config: EngineConfig,
    worker_id: String,
    /// Set by the worker while every execution slot is taken. An idle resident body (only
    /// hooks/timers pending) parks at once instead of holding its slot for `park_after`, so a
    /// newly due run is never starved by runs that are merely waiting.
    capacity_pressure: std::sync::atomic::AtomicBool,
    /// Set only by [`crate::testing::write_earlier_order`].
    earlier_order: std::sync::atomic::AtomicBool,
}

impl Engine {
    pub fn new(store: SharedStore, registry: WorkflowRegistry, config: EngineConfig) -> Arc<Self> {
        Self::with_clock(store, registry, config, Arc::new(SystemClock))
    }

    pub fn with_clock(
        store: SharedStore,
        registry: WorkflowRegistry,
        config: EngineConfig,
        clock: SharedClock,
    ) -> Arc<Self> {
        Arc::new(Self {
            // Debug builds reject store calls made from inside a workflow body poll.
            store: crate::body_guard::guard(store),
            registry,
            clock,
            config,
            worker_id: create_worker_id(),
            capacity_pressure: std::sync::atomic::AtomicBool::new(false),
            earlier_order: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Whether the worker currently has no free execution slot.
    pub fn capacity_pressure(&self) -> bool {
        self.capacity_pressure
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn set_capacity_pressure(&self, saturated: bool) {
        self.capacity_pressure
            .store(saturated, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn writes_earlier_order(&self) -> bool {
        self.earlier_order
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn write_earlier_order(&self) {
        self.earlier_order
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn store(&self) -> &SharedStore {
        &self.store
    }
    pub fn registry(&self) -> &WorkflowRegistry {
        &self.registry
    }
    pub fn clock(&self) -> &SharedClock {
        &self.clock
    }
    pub fn config(&self) -> &EngineConfig {
        &self.config
    }
    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }
    pub fn deployment_id(&self) -> &str {
        &self.config.deployment_id
    }

    /// Starts a run of `workflow_id` (a registered id such as `workflow//adam//workflowEntry`).
    pub async fn start(
        self: &Arc<Self>,
        workflow_id: &str,
        input: JsonValue,
        options: StartOptions,
    ) -> Result<RunHandle, WorkflowError> {
        self.start_with_session_projection(workflow_id, input, options, None)
            .await
    }

    /// Starts a Session with its native publication baseline in the same event transaction.
    /// The carrier is native source data, not a deserialized command capability.
    pub async fn start_session_publication(
        self: &Arc<Self>,
        workflow_id: &str,
        input: JsonValue,
        options: StartOptions,
        projection: SessionPublicationStart,
    ) -> Result<RunHandle, WorkflowError> {
        if !self.store.supports_atomic_publication() {
            return Err(WorldError::ExecutionFencingUnsupported.into());
        }
        self.start_with_session_projection(
            workflow_id,
            input,
            options,
            Some(NativeSessionEventProjection::Start(projection)),
        )
        .await
    }

    async fn start_with_session_projection(
        self: &Arc<Self>,
        workflow_id: &str,
        input: JsonValue,
        options: StartOptions,
        projection: Option<NativeSessionEventProjection>,
    ) -> Result<RunHandle, WorkflowError> {
        if options.start_hook.is_some() && !self.store.supports_atomic_start_hook() {
            return Err(WorldError::InvalidRequest(
                "The workflow store does not support atomic start hooks.".into(),
            )
            .into());
        }
        let deployment_id = match options.deployment_id.as_deref() {
            None | Some("latest") => self.config.deployment_id.clone(),
            Some("") => {
                return Err(WorkflowError::failed(
                    "Workflow starts require an exact deployment id.",
                ));
            }
            Some(id) => id.to_string(),
        };
        let mut attributes = options.attributes.clone();
        let mut allow_reserved = options.allow_reserved_attributes;
        if let Some(retention) = options.retention {
            attributes.insert(
                RETENTION_ATTRIBUTE.into(),
                retention.attribute_value().into(),
            );
            allow_reserved = true;
        }
        let run_id = options.run_id.clone().unwrap_or_else(create_run_id);
        let request = CreateEvent::new(
            None,
            EventData::RunCreated {
                deployment_id,
                workflow_name: workflow_id.to_string(),
                input,
                attributes: if attributes.is_empty() {
                    None
                } else {
                    Some(attributes)
                },
                allow_reserved_attributes: allow_reserved,
                execution_context: options.execution_context,
            },
        );
        let params = CreateEventParams {
            event_count: None,
            run_id: Some(run_id),
            start_hook: options.start_hook,
        };
        let result = match projection {
            Some(projection) => {
                self.store
                    .create_session_event(None, request, params, projection)
                    .await?
            }
            None => self.store.create_event(None, request, params).await?,
        };
        Ok(RunHandle {
            engine: Arc::clone(self),
            run_id: result.run.run_id,
        })
    }

    pub fn get_run(self: &Arc<Self>, run_id: &str) -> RunHandle {
        RunHandle {
            engine: Arc::clone(self),
            run_id: run_id.to_string(),
        }
    }

    /// Cancels a run. Idempotent for already-terminal runs.
    pub async fn cancel_run(
        &self,
        run_id: &str,
        cancel_reason: Option<String>,
    ) -> Result<(), WorldError> {
        match self
            .store
            .create_event(
                Some(run_id),
                CreateEvent::new(None, EventData::RunCancelled { cancel_reason }),
                CreateEventParams::default(),
            )
            .await
        {
            Ok(result) => self.purge_terminal_payloads(&result.run).await,
            Err(error @ (WorldError::EntityConflict(_) | WorldError::RunExpired(_))) => {
                // A source/publication conflict is not proof that cancellation happened.
                // Only an actual terminal run and its native closure receipt can make this
                // administrative retry successful. Explicit-Zero tombstones are verified by
                // the backend without resurrecting their purged payloads.
                let metadata = self.store.get_run_metadata(run_id).await?;
                if !metadata.status.is_terminal() {
                    return Err(error);
                }
                self.store.verify_session_terminal_publication(run_id).await
            }
            Err(error) => Err(error),
        }
    }

    /// Native stores delete at terminal commit; this preserves the explicit-zero engine
    /// behavior for custom stores that enforce deletion through `purge_run` instead.
    pub(crate) async fn purge_terminal_payloads(
        &self,
        run: &WorkflowRun,
    ) -> Result<(), WorldError> {
        if run.is_terminal() && run.retention == RunRetention::Zero {
            self.store.purge_run(&run.run_id, self.clock.now()).await?;
        }
        Ok(())
    }

    /// The active hook owning `token` (`getHookByToken`). Hooks of ended runs are not found.
    pub async fn get_hook_by_token(&self, token: &str) -> Result<Hook, WorldError> {
        self.store.get_hook_by_token(token).await
    }

    /// Delivers `payload` to the hook owning `token` (`resumeHook`). Errors with `HookNotFound`
    /// when no active hook owns the token and `RunExpired` when its run has ended.
    pub async fn resume_hook(
        &self,
        token: &str,
        payload: JsonValue,
    ) -> Result<ResumedHook, WorldError> {
        self.resume_hook_with_id(token, payload, None).await
    }

    /// [`Engine::resume_hook`] with an explicit resume id so retries converge on one event.
    pub async fn resume_hook_with_id(
        &self,
        token: &str,
        payload: JsonValue,
        resume_id: Option<String>,
    ) -> Result<ResumedHook, WorldError> {
        let hook = self.store.get_hook_by_token(token).await?;
        self.resume_resolved_hook(hook, payload, resume_id, None, None)
            .await
    }

    /// Resumes only the exact hook whose persisted purpose authorizes this callback route.
    /// Purpose and system/webhook checks precede the write; token reuse cannot select another hook.
    pub async fn resume_hook_for_purpose(
        &self,
        token: &str,
        payload: JsonValue,
        allowed: &[HookPurpose],
    ) -> Result<ResumedHook, WorldError> {
        let hook = self.store.get_hook_by_token(token).await?;
        if hook.is_webhook
            || hook
                .purpose
                .is_none_or(|purpose| !allowed.contains(&purpose))
            || hook.is_system != (hook.purpose == Some(HookPurpose::SessionInbox))
        {
            return Err(WorldError::HookNotFound(token.to_string()));
        }
        let purpose = hook.purpose;
        self.resume_resolved_hook(hook, payload, None, purpose, None)
            .await
    }

    /// Delivers to an exact persisted hook, retaining its purpose and ownership checks.
    pub async fn resume_hook_by_id_for_purpose(
        &self,
        run_id: &str,
        hook_id: &str,
        token: &str,
        payload: JsonValue,
        purpose: HookPurpose,
    ) -> Result<ResumedHook, WorldError> {
        self.resume_hook_by_id_for_purpose_with_id(run_id, hook_id, token, payload, purpose, None)
            .await
    }

    /// Delivers to the exact guarded hook, deduplicating only an identical supplied identity.
    /// A repeated id must retain the hook, purpose, token, and complete caller-bearing payload.
    pub async fn resume_hook_by_id_for_purpose_with_id(
        &self,
        run_id: &str,
        hook_id: &str,
        token: &str,
        payload: JsonValue,
        purpose: HookPurpose,
        resume_id: Option<String>,
    ) -> Result<ResumedHook, WorldError> {
        self.resume_exact_hook(run_id, hook_id, token, payload, purpose, None, resume_id)
            .await
    }

    /// Registers the actual accepted Session command with its guarded HookReceived event.
    pub async fn resume_session_publication(
        &self,
        run_id: &str,
        hook_id: &str,
        token: &str,
        payload: JsonValue,
        projection: SessionIngressProjection,
    ) -> Result<ResumedHook, WorldError> {
        self.resume_session_publication_with_id(run_id, hook_id, token, payload, projection, None)
            .await
    }

    /// Atomically registers a guarded Session command with an exact repeatable transport identity.
    /// The identity binds the entire HookReceived payload, including its original caller.
    pub async fn resume_session_publication_with_id(
        &self,
        run_id: &str,
        hook_id: &str,
        token: &str,
        payload: JsonValue,
        projection: SessionIngressProjection,
        resume_id: Option<String>,
    ) -> Result<ResumedHook, WorldError> {
        if !self.store.supports_atomic_publication() {
            return Err(WorldError::ExecutionFencingUnsupported);
        }
        self.resume_exact_hook(
            run_id,
            hook_id,
            token,
            payload,
            HookPurpose::SessionInbox,
            Some(NativeSessionEventProjection::Ingress(projection)),
            resume_id,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keeps the exact hook owner, purpose, projection and transport identity together"
    )]
    async fn resume_exact_hook(
        &self,
        run_id: &str,
        hook_id: &str,
        token: &str,
        payload: JsonValue,
        purpose: HookPurpose,
        projection: Option<NativeSessionEventProjection>,
        resume_id: Option<String>,
    ) -> Result<ResumedHook, WorldError> {
        let hook = self.store.get_hook(hook_id).await?;
        if hook.run_id != run_id
            || hook.token != token
            || hook.purpose != Some(purpose)
            || hook.is_webhook
            || hook.is_system != (purpose == HookPurpose::SessionInbox)
        {
            return Err(WorldError::HookNotFound(hook_id.into()));
        }
        self.resume_resolved_hook(hook, payload, resume_id, Some(purpose), projection)
            .await
    }

    async fn resume_resolved_hook(
        &self,
        hook: Hook,
        payload: JsonValue,
        resume_id: Option<String>,
        expected_purpose: Option<HookPurpose>,
        projection: Option<NativeSessionEventProjection>,
    ) -> Result<ResumedHook, WorldError> {
        let mut request = CreateEvent::new(
            Some(&hook.hook_id),
            EventData::HookReceived {
                token: Some(hook.token.clone()),
                expected_purpose,
                payload,
            },
        );
        if let Some(resume_id) = resume_id {
            request = request.with_resume_id(resume_id);
        }
        #[cfg(debug_assertions)]
        crate::body_guard::assert_outside_body(if projection.is_some() {
            "create_session_event"
        } else {
            "create_event"
        });
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| {
            WorldError::Storage("Native hook writes require an active Tokio runtime".into())
        })?;
        let store = self.store.clone();
        let run_id = hook.run_id.clone();
        let params = CreateEventParams::default();
        let handle = runtime.spawn(
            async move {
                match projection {
                    Some(projection) => {
                        store
                            .create_session_event(Some(&run_id), request, params, projection)
                            .await
                    }
                    None => store.create_event(Some(&run_id), request, params).await,
                }
            }
            .instrument(tracing::Span::current()),
        );
        let mut pending = HookWriteTask {
            handle,
            armed: true,
        };
        let result = (&mut pending.handle).await;
        pending.armed = false;
        let result = result.map_err(|_| {
            WorldError::Storage("Native hook write task did not return an acknowledgement".into())
        })??;
        Ok(ResumedHook {
            run_id: hook.run_id,
            hook_id: hook.hook_id,
            token: hook.token,
            metadata: hook.metadata,
            event: result.event,
        })
    }

    pub async fn set_attributes(
        &self,
        run_id: &str,
        changes: Vec<AttributeChange>,
        allow_reserved: bool,
    ) -> Result<BTreeMap<String, String>, WorldError> {
        self.store
            .set_attributes(run_id, changes, allow_reserved)
            .await
    }

    /// Claims and executes one run inline until it parks or ends. Used by tests and by
    /// `adam dev` to drive runs without a background worker.
    pub async fn execute_once(
        self: &Arc<Self>,
        run_id: &str,
    ) -> Result<ExecutionOutcome, WorldError> {
        let now = self.clock.now();
        let Some(lease) = self
            .store
            .claim_run(run_id, &self.worker_id, now, self.config.lease_ms)
            .await?
        else {
            let run = self.store.get_run(run_id).await?;
            if run.is_terminal() {
                return Ok(ExecutionOutcome::Terminal(run.status));
            }
            return Ok(ExecutionOutcome::LeaseLost);
        };
        execute_run(Arc::clone(self), lease).await
    }

    /// Drives a run inline until it is terminal or parked on external input. Fires due timers by
    /// re-executing when the park is timed; returns the final outcome.
    pub async fn drive(self: &Arc<Self>, run_id: &str) -> Result<ExecutionOutcome, WorldError> {
        loop {
            let outcome = self.execute_once(run_id).await?;
            match outcome {
                ExecutionOutcome::Parked { wake_at: Some(at) } => {
                    let now = self.clock.now();
                    if at > now {
                        let wait = (at - now).to_std().unwrap_or_default();
                        tokio::time::sleep(wait.min(Duration::from_millis(250))).await;
                    }
                    continue;
                }
                other => return Ok(other),
            }
        }
    }

    /// Spawns a background worker that claims and executes due runs.
    pub fn spawn_worker(self: &Arc<Self>) -> WorkerHandle {
        Worker::spawn(Arc::clone(self))
    }

    /// Purges every run whose retention window has passed (terminal, non-zero retention, and
    /// `retention_expires_at <= now`), up to `limit`. Returns how many were purged. Safe to call
    /// from multiple workers/processes concurrently: `purge_run` is idempotent, so a run two
    /// sweepers both pick up is simply purged twice with the second a no-op.
    pub async fn sweep_once(&self, limit: usize) -> Result<usize, WorldError> {
        let now = self.clock.now();
        let due = self.store.list_retention_due(now, limit).await?;
        for run_id in &due {
            self.store.purge_run(run_id, now).await?;
        }
        Ok(due.len())
    }

    /// Ends unfinished runs that no live worker has claimed for
    /// [`EngineConfig::retire_unclaimed_after`] and that have been idle as long, by cancelling
    /// them with [`DEPLOYMENT_RETIRED`], up to `limit`. Returns how many it ended. A Session
    /// ended this way closes visibly: its clients see it end, and a message sent to it is refused
    /// as no longer active instead of waiting in an inbox no worker will read.
    pub async fn retire_unclaimed_once(&self, limit: usize) -> Result<usize, WorldError> {
        let Some(after) = self.config.retire_unclaimed_after else {
            return Ok(0);
        };
        let after = chrono::Duration::from_std(after)
            .map_err(|error| WorldError::Storage(error.to_string()))?;
        let now = self.clock.now();
        let cutoff = now - after;
        let unclaimed = self
            .store
            .list_unclaimed_runs(cutoff, cutoff, cutoff - after, limit)
            .await?;
        let mut retired = 0;
        for run_id in &unclaimed {
            match self
                .cancel_run(run_id, Some(DEPLOYMENT_RETIRED.to_string()))
                .await
            {
                Ok(()) => {
                    tracing::warn!(%run_id, "ended a run no live worker claims: deployment retired");
                    retired += 1;
                }
                // It finished or was taken over since it was listed.
                Err(error) => tracing::warn!(%run_id, %error, "could not retire an unclaimed run"),
            }
        }
        Ok(retired)
    }

    /// Spawns a background sweeper that calls [`Engine::sweep_once`] every `interval`, purging up
    /// to `batch_limit` due runs per tick. `adam-host`'s startup spawns one alongside the worker.
    pub fn run_sweeper(self: &Arc<Self>, interval: Duration, batch_limit: usize) -> SweeperHandle {
        Sweeper::spawn(Arc::clone(self), interval, batch_limit)
    }

    pub fn readable(self: &Arc<Self>, run_id: &str, options: RunReadableOptions) -> RunReadable {
        RunReadable::new(self.store.clone(), run_id.to_string(), options)
    }

    pub fn writable(&self, run_id: &str, namespace: Option<&str>) -> RunWritable {
        RunWritable::new(self.store.clone(), run_id.to_string(), namespace)
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }
}

/// Handle to one run (`Run` in `@workflow/core`).
#[derive(Clone)]
pub struct RunHandle {
    engine: Arc<Engine>,
    run_id: String,
}

impl std::fmt::Debug for RunHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunHandle")
            .field("run_id", &self.run_id)
            .finish()
    }
}

impl RunHandle {
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    pub async fn get(&self) -> Result<WorkflowRun, WorldError> {
        self.engine.store.get_run(&self.run_id).await
    }

    pub async fn status(&self) -> Result<RunStatus, WorldError> {
        Ok(self.get().await?.status)
    }

    pub async fn exists(&self) -> bool {
        self.get().await.is_ok()
    }

    /// Waits until the run is terminal, up to `timeout`, returning the latest snapshot.
    pub async fn wait_for_terminal(&self, timeout: Duration) -> Result<WorkflowRun, WorldError> {
        self.engine
            .store
            .wait_for_terminal_status(&self.run_id, timeout)
            .await
    }

    /// The run's output once it completes; errors for failed or cancelled runs.
    pub async fn return_value(&self) -> Result<JsonValue, WorkflowError> {
        loop {
            let run = self.wait_for_terminal(Duration::from_secs(30)).await?;
            match run.status {
                RunStatus::Completed => return Ok(run.output.unwrap_or(JsonValue::Null)),
                RunStatus::Failed => {
                    return Err(WorkflowError::RunFailed {
                        run_id: self.run_id.clone(),
                        error: run.error.unwrap_or_else(|| {
                            crate::error::StructuredError::new("Workflow run failed")
                        }),
                    });
                }
                RunStatus::Cancelled => return Err(WorkflowError::Cancelled(self.run_id.clone())),
                RunStatus::Pending | RunStatus::Running => continue,
            }
        }
    }

    pub async fn cancel(&self, cancel_reason: Option<String>) -> Result<(), WorldError> {
        self.engine.cancel_run(&self.run_id, cancel_reason).await
    }

    pub fn readable(&self, options: RunReadableOptions) -> RunReadable {
        self.engine.readable(&self.run_id, options)
    }

    pub fn writable(&self, namespace: Option<&str>) -> RunWritable {
        self.engine.writable(&self.run_id, namespace)
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }
}

#[cfg(test)]
mod hook_write_task_tests {
    use super::*;

    struct TaskDropped(Option<tokio::sync::oneshot::Sender<()>>);

    impl Drop for TaskDropped {
        fn drop(&mut self) {
            if let Some(signal) = self.0.take() {
                let _ = signal.send(());
            }
        }
    }

    #[tokio::test]
    async fn dropped_hook_write_guard_aborts_its_started_task() {
        let (entered, started) = tokio::sync::oneshot::channel();
        let (signal, dropped) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            let _signal = TaskDropped(Some(signal));
            entered.send(()).unwrap();
            std::future::pending::<Result<EventResult, WorldError>>().await
        });
        let guard = HookWriteTask {
            handle,
            armed: true,
        };
        started.await.unwrap();
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), dropped)
            .await
            .unwrap()
            .unwrap();
    }
}
