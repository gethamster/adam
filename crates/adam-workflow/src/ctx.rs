//! The workflow-side context: every durable effect a body performs is registered here as an
//! operation with a replay-stable correlation id, and delivered back by the executor.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};

use crate::error::{StepError, StructuredError, WorkflowError};
use crate::model::{AttributeChange, HookPurpose, JsonValue};
use crate::streams::RunWritable;

/// The engine handle a step body receives.
#[derive(Clone)]
pub struct StepCtx {
    pub run_id: String,
    pub step_id: String,
    pub step_name: String,
    pub attempt: u32,
    pub workflow_name: String,
    pub engine: Arc<crate::engine::Engine>,
    /// Captured native acquisition and attempt. Inline calls without an executor have none.
    #[doc(hidden)]
    pub owner: Option<crate::store::ExecutionOwner>,
}

impl StepCtx {
    pub fn engine(&self) -> &Arc<crate::engine::Engine> {
        &self.engine
    }

    /// Binds a writer copy once; later callbacks retain this attempt rather than the latest one.
    pub fn bind_writable(&self, writable: &RunWritable) -> Result<RunWritable, crate::WorldError> {
        let owner = self
            .owner
            .as_ref()
            .ok_or(crate::WorldError::ExecutionFencingUnsupported)?;
        if writable.run_id() != self.run_id
            || owner.lease.run_id != self.run_id
            || !owner
                .step
                .as_ref()
                .is_some_and(|step| step.step_id == self.step_id && step.attempt == self.attempt)
        {
            return Err(crate::WorldError::ExecutionOwnershipLost);
        }
        writable.with_owner(owner.clone())
    }

    pub fn writable(&self, namespace: Option<&str>) -> Result<RunWritable, crate::WorldError> {
        self.bind_writable(&RunWritable::new(
            self.engine.store().clone(),
            self.run_id.clone(),
            namespace,
        ))
    }
}

tokio::task_local! {
    /// The step whose body the current task is running (set by the executor around each step
    /// attempt), so a step composed inside it inherits its identity.
    pub(crate) static ENCLOSING_STEP: StepCtx;
}

pub type StepBody = Arc<
    dyn Fn(StepCtx, JsonValue) -> BoxFuture<'static, Result<JsonValue, StepError>> + Send + Sync,
>;

/// What a step's body does to the world outside the run, which decides what a resume may do
/// with an attempt that started and never recorded its result.
///
/// Neither eve nor its workflow SDK has this: there every step runs at least once and a tool
/// passes an idempotency key to the destination. The once-only rule follows AgentRun's recovery
/// journal and its TLA+ receipts model (Parcha-ai/agentrun `spec/receipts`, Apache-2.0): an
/// effect is admitted to the journal before it goes out, and a resume refuses one admitted and
/// never completed instead of sending it again.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StepEffect {
    /// Safe to run again: reads, writes to the run's own journal, streams or sandbox, and outside
    /// calls that carry an idempotency key the destination honours. Runs at least once and
    /// retries up to [`StepOptions::max_retries`].
    #[default]
    Repeatable,
    /// Sends something outside the system that the destination cannot recognise as a repeat
    /// (post a comment, push, raise a change, send a message). The attempt is admitted to the
    /// journal (`step_started`) before the body runs, and the step gets exactly one attempt:
    /// `max_retries` is ignored. A body error is a known outcome and fails the step. A resume that
    /// finds the attempt started with no recorded result does not run the body again: the step
    /// fails with [`STEP_INTERRUPTED`] (see [`WorkflowError::is_interrupted`]).
    OnceOnly,
}

/// The error code of a once-only step a resume found started and unfinished.
pub const STEP_INTERRUPTED: &str = "STEP_INTERRUPTED";

/// Per-step options.
#[derive(Clone, Debug)]
pub struct StepOptions {
    /// Retries after the first attempt (eve's default is 3). Ignored for a once-only step.
    pub max_retries: u32,
    /// Whether a cut-off attempt may run again. See [`StepEffect`].
    pub effect: StepEffect,
}

impl Default for StepOptions {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_STEP_MAX_RETRIES,
            effect: StepEffect::Repeatable,
        }
    }
}

impl StepOptions {
    /// Options for a once-only step: one attempt, marked interrupted if a resume finds it cut off.
    pub fn once_only() -> Self {
        Self {
            max_retries: 0,
            effect: StepEffect::OnceOnly,
        }
    }

    /// Retries a step's attempts may use: none for a once-only step.
    pub(crate) fn effective_max_retries(&self) -> u32 {
        match self.effect {
            StepEffect::Repeatable => self.max_retries,
            StepEffect::OnceOnly => 0,
        }
    }
}

pub const DEFAULT_STEP_MAX_RETRIES: u32 = 3;

/// Options for [`WorkflowCtx::create_hook`].
#[derive(Clone, Debug, Default)]
pub struct HookOptions {
    /// Explicit token; generated when absent.
    pub token: Option<String>,
    pub metadata: Option<JsonValue>,
    /// Framework callback authority, persisted independently of caller-provided payloads.
    pub purpose: Option<HookPurpose>,
    pub is_system: bool,
    pub is_webhook: bool,
    /// Keep the token reserved for this long after the run ends.
    pub min_retention: Option<chrono::Duration>,
}

pub(crate) struct StepOp {
    pub name: String,
    pub input: JsonValue,
    pub body: Option<StepBody>,
    pub options: StepOptions,
    pub created: bool,
    pub materializing: bool,
    pub running: bool,
    pub outcome: Option<Result<JsonValue, WorkflowError>>,
    pub waker: Option<Waker>,
}

pub(crate) struct HookOp {
    pub token: String,
    pub metadata: Option<JsonValue>,
    pub purpose: Option<HookPurpose>,
    pub is_system: bool,
    pub is_webhook: bool,
    pub retention_until: Option<DateTime<Utc>>,
    pub created: bool,
    pub materializing: bool,
    /// `Some(None)` once registration is confirmed, `Some(Some(run))` on a token conflict.
    pub registration: Option<Option<String>>,
    pub payloads: VecDeque<ReceivedHookPayload>,
    pub dispose_requested: bool,
    pub disposed_in_log: bool,
    pub disposing: bool,
    pub waker: Option<Waker>,
}

pub(crate) struct WaitOp {
    pub resume_at: DateTime<Utc>,
    pub created: bool,
    pub materializing: bool,
    pub completed: bool,
    pub waker: Option<Waker>,
}

pub(crate) struct AttrOp {
    pub changes: Vec<AttributeChange>,
    pub allow_reserved: bool,
    pub created: bool,
    pub materializing: bool,
    pub waker: Option<Waker>,
}

pub(crate) enum Op {
    Step(StepOp),
    Hook(HookOp),
    Wait(WaitOp),
    Attr(AttrOp),
}

/// Replay-stable state shared between a run's body and its executor.
pub(crate) struct RunState {
    pub run_id: String,
    pub workflow_name: String,
    pub deployment_id: String,
    pub started_at: DateTime<Utc>,
    pub mint: u64,
    pub ops: indexmap::IndexMap<String, Op>,
    /// Exact current-run hook identities already retained by the durable journal.
    pub recorded_hook_tokens: HashMap<String, String>,
    /// The operations history held when this execution began, by position. Steps carry their name.
    pub recorded_operations: BTreeMap<u64, Option<String>>,
    pub clock: DateTime<Utc>,
    pub cancelled: bool,
    pub random_counter: u64,
    pub body_waker: Option<Waker>,
    pub session_continuation: Option<crate::session_continuation::ContinuationRuntime>,
}

impl RunState {
    /// Correlation ids are replay-stable (a per-run counter) and globally unique (they carry
    /// the run's ULID), since hooks and steps are addressable across runs.
    fn mint(&mut self, kind: &str) -> String {
        let id = self.next_id(kind);
        self.mint += 1;
        id
    }

    fn next_id(&self, kind: &str) -> String {
        let run = self
            .run_id
            .strip_prefix(crate::ids::RUN_ID_PREFIX)
            .unwrap_or(&self.run_id);
        format!("{kind}_{run}_{:06}", self.mint + 1)
    }

    /// Wakes the body so it observes a delivery.
    pub(crate) fn wake_body(&self) {
        if let Some(waker) = &self.body_waker {
            waker.wake_by_ref();
        }
    }
}

/// The position [`RunState::next_id`] wrote into a correlation id of this run.
pub(crate) fn operation_position(run_id: &str, correlation_id: &str) -> Option<u64> {
    let run = run_id
        .strip_prefix(crate::ids::RUN_ID_PREFIX)
        .unwrap_or(run_id);
    let (operation, position) = correlation_id.rsplit_once('_')?;
    let (_, owner) = operation.split_once('_')?;
    (owner == run).then(|| position.parse().ok()).flatten()
}

/// Metadata about the executing run (`getWorkflowMetadata`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowMetadata {
    pub workflow_name: String,
    pub run_id: String,
    pub deployment_id: String,
    pub started_at: DateTime<Utc>,
}

/// The handle a workflow body uses for every durable effect. Cheap to clone.
#[derive(Clone)]
pub struct WorkflowCtx {
    pub(crate) state: Arc<Mutex<RunState>>,
    pub(crate) engine: Arc<crate::engine::Engine>,
}

impl WorkflowCtx {
    /// Capture the actual enclosing native attempt for framework-owned indexed operations.
    /// Detached callbacks retain this captured owner; they cannot acquire a newer attempt.
    #[doc(hidden)]
    pub fn session_step_context(&self) -> Option<StepCtx> {
        self.session_checkpoint_refs()?;
        ENCLOSING_STEP
            .try_with(Clone::clone)
            .ok()
            .filter(|step| step.run_id == self.run_id() && step.owner.is_some())
    }

    pub fn supports_session_continuations(&self) -> bool {
        self.state.lock().session_continuation.is_some()
    }

    /// Opens an active hook from a verified native Session continuation without minting a new
    /// operation. Caller input cannot nominate a hook owned by another run or purpose.
    pub fn resume_session_hook(
        &self,
        token: &str,
        purpose: HookPurpose,
    ) -> Result<HookHandle, WorkflowError> {
        let state = self.state.lock();
        if state
            .session_continuation
            .as_ref()
            .and_then(|runtime| runtime.resume.as_ref())
            .is_none()
        {
            return Err(WorkflowError::failed(
                "No saved Session continuation is active.",
            ));
        }
        let id = state
            .ops
            .iter()
            .find_map(|(id, op)| match op {
                Op::Hook(hook)
                    if hook.token == token
                        && hook.purpose == Some(purpose)
                        && hook.created
                        && hook.registration == Some(None)
                        && !hook.dispose_requested =>
                {
                    Some(id.clone())
                }
                _ => None,
            })
            .ok_or_else(|| {
                WorkflowError::failed("The saved Session hook could not be verified.")
            })?;
        Ok(HookHandle {
            ctx: self.clone(),
            id,
            token: token.into(),
            step_mode: false,
        })
    }

    pub fn run_id(&self) -> String {
        self.state.lock().run_id.clone()
    }

    /// Releases what the store keeps in memory to speed up this run's reads (see
    /// [`crate::WorldStore::release_run_caches`]). Memory only and idempotent, so it is safe in a
    /// workflow body and on replay.
    pub fn release_run_caches(&self) {
        self.engine.store().release_run_caches(&self.run_id());
    }

    pub fn metadata(&self) -> WorkflowMetadata {
        let state = self.state.lock();
        WorkflowMetadata {
            workflow_name: state.workflow_name.clone(),
            run_id: state.run_id.clone(),
            deployment_id: state.deployment_id.clone(),
            started_at: state.started_at,
        }
    }

    /// The replay-stable clock: the run's start time advanced by every event delivered so far.
    pub fn now(&self) -> DateTime<Utc> {
        self.state.lock().clock
    }

    /// Deterministic pseudo-random bytes derived from the run id and a draw counter.
    pub fn random_bytes(&self, len: usize) -> Vec<u8> {
        let mut state = self.state.lock();
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            state.random_counter += 1;
            let mut hasher = Sha256::new();
            hasher.update(state.run_id.as_bytes());
            hasher.update(state.random_counter.to_be_bytes());
            out.extend_from_slice(&hasher.finalize());
        }
        out.truncate(len);
        out
    }

    /// A deterministic, replay-stable identifier (`<prefix>_<hex>`).
    pub fn random_id(&self, prefix: &str) -> String {
        format!("{prefix}_{}", hex::encode(self.random_bytes(12)))
    }

    /// Runs `body` as a durable step: at least once, memoized by its position in the body.
    pub fn step<F, Fut>(&self, name: &str, input: JsonValue, body: F) -> StepFuture
    where
        F: Fn(StepCtx, JsonValue) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<JsonValue, StepError>> + Send + 'static,
    {
        self.step_with(name, input, StepOptions::default(), body)
    }

    /// Runs `body` as a once-only step ([`StepEffect::OnceOnly`]): at most one attempt, and an
    /// attempt cut off before its result was recorded settles as interrupted, never sent again.
    pub fn step_once<F, Fut>(&self, name: &str, input: JsonValue, body: F) -> StepFuture
    where
        F: Fn(StepCtx, JsonValue) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<JsonValue, StepError>> + Send + 'static,
    {
        self.step_with(name, input, StepOptions::once_only(), body)
    }

    /// Registers a step that marks a place where the body now orders its operations differently
    /// than an earlier build did. `None` when history goes on here without this mark: it was
    /// written in the earlier order and must be replayed in it.
    pub fn order_mark(&self, name: &str) -> Option<StepFuture> {
        if crate::body_guard::in_workflow_body_poll() {
            if self.engine.writes_earlier_order() {
                return None;
            }
            let state = self.state.lock();
            let next = state.mint + 1;
            if let Some((position, step)) = state.recorded_operations.range(next..).next()
                && (*position != next || step.as_deref() != Some(name))
            {
                return None;
            }
        }
        Some(self.step(name, JsonValue::Null, |_, _| async { Ok(JsonValue::Null) }))
    }

    pub fn step_with<F, Fut>(
        &self,
        name: &str,
        input: JsonValue,
        options: StepOptions,
        body: F,
    ) -> StepFuture
    where
        F: Fn(StepCtx, JsonValue) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<JsonValue, StepError>> + Send + 'static,
    {
        // A step called from inside another step's body is a plain function call, not a new
        // durable operation (the workflow SDK's `"use step"` composition rule, which eve's task
        // admission helpers rely on: "none of these are steps themselves so dispatch and tool
        // steps can compose them inside one durable boundary"). Journaling it would register an
        // op the replayed body never registers (the enclosing step's result is replayed, not
        // re-run), so a run that parks and replays would diverge. Body ops are only ever
        // registered while the executor polls the body; any other caller is a step body.
        if !crate::body_guard::in_workflow_body_poll() {
            let step = ENCLOSING_STEP.try_with(Clone::clone).unwrap_or_else(|_| {
                let state = self.state.lock();
                StepCtx {
                    run_id: state.run_id.clone(),
                    step_id: String::new(),
                    step_name: name.to_string(),
                    attempt: 1,
                    workflow_name: state.workflow_name.clone(),
                    engine: Arc::clone(&self.engine),
                    owner: None,
                }
            });
            let name = name.to_string();
            let future = body(step, input);
            return StepFuture {
                ctx: self.clone(),
                id: String::new(),
                inline: Some(Box::pin(async move {
                    future.await.map_err(|error| WorkflowError::StepFailed {
                        step_id: name,
                        error: StructuredError::new(error.to_string()),
                    })
                })),
            };
        }
        let boxed: StepBody = Arc::new(move |ctx, input| Box::pin(body(ctx, input)));
        let mut state = self.state.lock();
        let id = state.mint("step");
        state.ops.insert(
            id.clone(),
            Op::Step(StepOp {
                name: name.to_string(),
                input,
                body: Some(boxed),
                options,
                created: false,
                materializing: false,
                running: false,
                outcome: None,
                waker: None,
            }),
        );
        StepFuture {
            ctx: self.clone(),
            id,
            inline: None,
        }
    }

    /// Registers a hook. The token is reserved once the executor commits `hook_created`.
    ///
    /// Only a workflow body can register a hook. Called from inside a step body (the workflow
    /// SDK's step mode, where `createHook()` throws "can only be called inside a workflow
    /// function") nothing is journaled: the returned handle fails every `next()` and
    /// `get_conflict()` with that error, and `dispose()` is a no-op. Journaling it would register
    /// an op the replayed body never re-registers (see `step_with`).
    pub fn create_hook(&self, options: HookOptions) -> HookHandle {
        self.create_hook_unless_cancelled(options, false)
            .expect("an uncancelled hook is always registered")
    }

    /// Suppresses a new hook on cancellation, preserving the next operation position.
    /// An exact already-journaled hook remains replayable, including its accepted answers.
    pub fn create_hook_unless_cancelled(
        &self,
        options: HookOptions,
        cancelled: bool,
    ) -> Option<HookHandle> {
        if !crate::body_guard::in_workflow_body_poll() {
            return (!cancelled).then(|| HookHandle {
                ctx: self.clone(),
                id: String::new(),
                token: options.token.unwrap_or_default(),
                step_mode: true,
            });
        }
        let mut state = self.state.lock();
        if cancelled
            && !state
                .recorded_hook_tokens
                .contains_key(&state.next_id("hook"))
        {
            return None;
        }
        let id = state.mint("hook");
        let token = match options.token {
            Some(token) if token.is_empty() => panic!(
                "`create_hook()` was called with an empty string token. Pass a non-empty token, or omit the `token` option to use a generated one."
            ),
            Some(token) => token,
            None if options.purpose.is_some() => state
                .recorded_hook_tokens
                .get(&id)
                .cloned()
                .unwrap_or_else(crate::ids::create_callback_hook_token),
            None => {
                // Deterministic: replay must mint the same token.
                let mut hasher = Sha256::new();
                hasher.update(state.run_id.as_bytes());
                hasher.update(id.as_bytes());
                format!("hk_{}", hex::encode(&hasher.finalize()[..16]))
            }
        };
        let retention_until = options.min_retention.map(|duration| state.clock + duration);
        state.ops.insert(
            id.clone(),
            Op::Hook(HookOp {
                token: token.clone(),
                metadata: options.metadata,
                purpose: options.purpose,
                is_system: options.is_system,
                is_webhook: options.is_webhook,
                retention_until,
                created: false,
                materializing: false,
                registration: None,
                payloads: VecDeque::new(),
                dispose_requested: false,
                disposed_in_log: false,
                disposing: false,
                waker: None,
            }),
        );
        Some(HookHandle {
            ctx: self.clone(),
            id,
            token,
            step_mode: false,
        })
    }

    /// Adopts the exact typed hook committed at run creation without minting a new operation.
    pub fn adopt_start_hook(
        &self,
        token: &str,
        purpose: HookPurpose,
    ) -> Result<HookHandle, WorkflowError> {
        if !crate::body_guard::in_workflow_body_poll() {
            return Err(WorkflowError::failed(
                "Start hooks can only be adopted inside a workflow body.",
            ));
        }
        let state = self.state.lock();
        let id = crate::ids::start_hook_id(&state.run_id);
        match state.ops.get(&id) {
            Some(Op::Hook(hook))
                if hook.token == token
                    && hook.purpose == Some(purpose)
                    && !hook.is_webhook
                    && hook.is_system == (purpose == HookPurpose::SessionInbox) =>
            {
                Ok(HookHandle {
                    ctx: self.clone(),
                    id,
                    token: token.into(),
                    step_mode: false,
                })
            }
            _ => Err(WorkflowError::ReplayDivergence(
                "The initial hook does not match its consumer.".into(),
            )),
        }
    }

    /// Sleeps durably until `until`.
    pub fn sleep_until(&self, until: DateTime<Utc>) -> SleepFuture {
        if !crate::body_guard::in_workflow_body_poll() {
            // Inside a step body a sleep is an ordinary timer, not a durable wait (see `step_with`).
            let delay = (until - self.engine.clock().now())
                .to_std()
                .unwrap_or_default();
            return SleepFuture::inline(self.clone(), delay);
        }
        let mut state = self.state.lock();
        let id = state.mint("wait");
        state.ops.insert(
            id.clone(),
            Op::Wait(WaitOp {
                resume_at: until,
                created: false,
                materializing: false,
                completed: false,
                waker: None,
            }),
        );
        SleepFuture {
            ctx: self.clone(),
            id,
            inline: None,
        }
    }

    /// Sleeps durably for `duration` measured from the replay-stable clock.
    pub fn sleep(&self, duration: chrono::Duration) -> SleepFuture {
        if !crate::body_guard::in_workflow_body_poll() {
            return SleepFuture::inline(self.clone(), duration.to_std().unwrap_or_default());
        }
        let until = self.now() + duration;
        self.sleep_until(until)
    }

    /// Records plaintext attributes on the run (`setAttributes`).
    ///
    /// From a workflow body this is a journaled `attr_set`. From inside a step body (the workflow
    /// SDK's step mode) it writes the attributes straight onto the run instead, unjournaled, as
    /// eve's `__builtin_set_attributes` step does through `world.runs.experimentalSetAttributes`:
    /// journaling it would register an op the replayed body never re-registers (see `step_with`).
    pub fn set_attributes(
        &self,
        changes: Vec<AttributeChange>,
        allow_reserved: bool,
    ) -> AttrFuture {
        if !crate::body_guard::in_workflow_body_poll() {
            let engine = Arc::clone(&self.engine);
            let run_id = self.run_id();
            return AttrFuture {
                ctx: self.clone(),
                id: String::new(),
                inline: Some(Box::pin(async move {
                    engine
                        .set_attributes(&run_id, changes, allow_reserved)
                        .await
                        .map(|_| ())
                        .map_err(|error| WorkflowError::failed(error.to_string()))
                })),
            };
        }
        let mut state = self.state.lock();
        let id = state.mint("attr");
        state.ops.insert(
            id.clone(),
            Op::Attr(AttrOp {
                changes,
                allow_reserved,
                created: false,
                materializing: false,
                waker: None,
            }),
        );
        AttrFuture {
            ctx: self.clone(),
            id,
            inline: None,
        }
    }

    /// A writer for this run's stream. Bodies hand it to steps; writes are not journaled.
    pub fn writable(&self, namespace: Option<&str>) -> RunWritable {
        RunWritable::new(self.engine.store().clone(), self.run_id(), namespace)
    }

    /// A writer for another run's stream (a parent anchoring a child's output).
    pub fn writable_for(&self, run_id: &str, namespace: Option<&str>) -> RunWritable {
        RunWritable::new(self.engine.store().clone(), run_id.to_string(), namespace)
    }

    /// Whether cancellation was delivered. Bodies are dropped on cancellation; this is for
    /// cooperative checks inside long joins.
    pub fn is_cancelled(&self) -> bool {
        self.state.lock().cancelled
    }
}

/// Future returned by [`WorkflowCtx::step`].
pub struct StepFuture {
    ctx: WorkflowCtx,
    id: String,
    /// Set for a step composed inside another step's body: it runs inline, unjournaled.
    inline: Option<BoxFuture<'static, Result<JsonValue, WorkflowError>>>,
}

impl StepFuture {
    pub fn step_id(&self) -> &str {
        &self.id
    }
}

impl Future for StepFuture {
    type Output = Result<JsonValue, WorkflowError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(inline) = self.inline.as_mut() {
            return inline.as_mut().poll(cx);
        }
        let mut state = self.ctx.state.lock();
        let Some(Op::Step(op)) = state.ops.get_mut(&self.id) else {
            return Poll::Ready(Err(WorkflowError::ReplayDivergence(format!(
                "step {} vanished",
                self.id
            ))));
        };
        if let Some(outcome) = op.outcome.take() {
            // The durable row remains authoritative; a consumed operation no longer needs
            // the session snapshot that was passed to its completed step.
            op.input = JsonValue::Null;
            return Poll::Ready(outcome);
        }
        op.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// A registered hook: an ordered source of payloads delivered through `resume_hook`.
#[derive(Clone)]
pub struct HookHandle {
    ctx: WorkflowCtx,
    id: String,
    token: String,
    /// Created inside a step body: never registered, and every read fails (see `create_hook`).
    step_mode: bool,
}

impl HookHandle {
    pub fn token(&self) -> &str {
        &self.token
    }

    pub fn hook_id(&self) -> &str {
        &self.id
    }

    /// Resolves with `None` once the hook is registered, or `Some(run_id)` when another active
    /// run owns the token.
    pub fn get_conflict(&self) -> HookConflictFuture {
        HookConflictFuture { hook: self.clone() }
    }

    /// The next payload, in delivery order. Errors with `HookConflict` when the token was taken.
    pub fn next(&self) -> HookNextFuture {
        HookNextFuture { hook: self.clone() }
    }

    /// The same next delivery, with its committed journal identity. No new operation or step
    /// key is allocated; ordinary `next()` remains the payload projection of this stream.
    pub fn next_received(&self) -> HookNextReceivedFuture {
        HookNextReceivedFuture { hook: self.clone() }
    }

    /// Disposes the hook, releasing its token. Pending `next()` awaiters never resolve.
    pub fn dispose(&self) {
        if self.step_mode {
            return;
        }
        let mut state = self.ctx.state.lock();
        if let Some(Op::Hook(op)) = state.ops.get_mut(&self.id) {
            op.dispose_requested = true;
            if let Some(waker) = op.waker.take() {
                waker.wake();
            }
        }
        state.wake_body();
    }
}

/// The workflow SDK's step-mode `createHook()` error.
fn step_mode_hook_error() -> WorkflowError {
    WorkflowError::failed("`createHook()` can only be called inside a workflow function")
}

pub struct HookConflictFuture {
    hook: HookHandle,
}

impl Future for HookConflictFuture {
    type Output = Result<Option<String>, WorkflowError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.hook.step_mode {
            return Poll::Ready(Err(step_mode_hook_error()));
        }
        let mut state = self.hook.ctx.state.lock();
        let Some(Op::Hook(op)) = state.ops.get_mut(&self.hook.id) else {
            return Poll::Ready(Err(WorkflowError::ReplayDivergence(format!(
                "hook {} vanished",
                self.hook.id
            ))));
        };
        match &op.registration {
            Some(outcome) => Poll::Ready(Ok(outcome.clone())),
            None => {
                op.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

pub struct HookNextFuture {
    hook: HookHandle,
}

/// Host-owned information from the committed HookReceived event. It cannot be deserialized
/// or constructed by a caller-supplied payload; the journal delivery path creates it.
#[derive(Clone, Debug)]
pub struct ReceivedHookPayload {
    pub(crate) payload: JsonValue,
    pub(crate) event_id: String,
    pub(crate) hook_metadata: Option<JsonValue>,
}

impl ReceivedHookPayload {
    pub fn payload(&self) -> &JsonValue {
        &self.payload
    }
    pub fn event_id(&self) -> &str {
        &self.event_id
    }
    pub fn hook_metadata(&self) -> Option<&JsonValue> {
        self.hook_metadata.as_ref()
    }
    pub fn into_payload(self) -> JsonValue {
        self.payload
    }
}

pub struct HookNextReceivedFuture {
    hook: HookHandle,
}

impl Future for HookNextReceivedFuture {
    type Output = Result<ReceivedHookPayload, WorkflowError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        poll_hook_received(&self.hook, cx)
    }
}

impl Future for HookNextFuture {
    type Output = Result<JsonValue, WorkflowError>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        poll_hook_received(&self.hook, cx)
            .map(|result| result.map(ReceivedHookPayload::into_payload))
    }
}

fn poll_hook_received(
    hook: &HookHandle,
    cx: &mut Context<'_>,
) -> Poll<Result<ReceivedHookPayload, WorkflowError>> {
    if hook.step_mode {
        return Poll::Ready(Err(step_mode_hook_error()));
    }
    let mut state = hook.ctx.state.lock();
    let Some(Op::Hook(op)) = state.ops.get_mut(&hook.id) else {
        return Poll::Ready(Err(WorkflowError::ReplayDivergence(format!(
            "hook {} vanished",
            hook.id
        ))));
    };
    if let Some(Some(conflicting_run_id)) = &op.registration {
        return Poll::Ready(Err(WorkflowError::HookConflict {
            token: op.token.clone(),
            conflicting_run_id: conflicting_run_id.clone(),
        }));
    }
    if let Some(payload) = op.payloads.pop_front() {
        return Poll::Ready(Ok(payload));
    }
    op.waker = Some(cx.waker().clone());
    Poll::Pending
}

/// Future returned by [`WorkflowCtx::sleep_until`].
pub struct SleepFuture {
    ctx: WorkflowCtx,
    id: String,
    /// Set for a sleep inside a step body: an ordinary, unjournaled timer.
    inline: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl SleepFuture {
    fn inline(ctx: WorkflowCtx, delay: std::time::Duration) -> Self {
        SleepFuture {
            ctx,
            id: String::new(),
            inline: Some(Box::pin(tokio::time::sleep(delay))),
        }
    }
}

impl Future for SleepFuture {
    type Output = Result<(), WorkflowError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(inline) = self.inline.as_mut() {
            return inline.as_mut().poll(cx).map(Ok);
        }
        let mut state = self.ctx.state.lock();
        let Some(Op::Wait(op)) = state.ops.get_mut(&self.id) else {
            return Poll::Ready(Err(WorkflowError::ReplayDivergence(format!(
                "wait {} vanished",
                self.id
            ))));
        };
        if op.completed {
            return Poll::Ready(Ok(()));
        }
        op.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Future returned by [`WorkflowCtx::set_attributes`]; resolves once the write is journaled.
pub struct AttrFuture {
    ctx: WorkflowCtx,
    id: String,
    /// Set for attributes written from inside a step body: a direct, unjournaled run write.
    inline: Option<BoxFuture<'static, Result<(), WorkflowError>>>,
}

impl Future for AttrFuture {
    type Output = Result<(), WorkflowError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(inline) = self.inline.as_mut() {
            return inline.as_mut().poll(cx);
        }
        let mut state = self.ctx.state.lock();
        let Some(Op::Attr(op)) = state.ops.get_mut(&self.id) else {
            return Poll::Ready(Err(WorkflowError::ReplayDivergence(format!(
                "attr {} vanished",
                self.id
            ))));
        };
        if op.created {
            return Poll::Ready(Ok(()));
        }
        op.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}
