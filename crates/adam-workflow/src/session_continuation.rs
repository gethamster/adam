//! Explicit continuation for native Sessions. Ordinary authored workflows still replay.
//!
//! A boundary can discard consumed operations only after application state, inbox positions,
//! and this executor position have committed together. The remaining event suffix covers work
//! after that boundary; it never reconstructs the session from its creation event.

use parking_lot::Mutex;
use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::ctx::{HookOp, Op, ReceivedHookPayload, RunState};
use crate::{
    ExecutionOwner, HookPurpose, JournalValueRef, JsonValue, SessionEffectRecord, SharedStore,
    StoreResult, WorkflowCtx, WorkflowError, WorldError,
};

/// Content selected by the current native Session cursor. Application hydration runs outside
/// the deterministic workflow body and resolves only this selected state.
#[derive(Clone, Debug)]
pub struct SessionResume {
    pub state: JournalValueRef,
    pub application: JournalValueRef,
}

pub type PreparedSessionResume = Arc<dyn Any + Send + Sync>;

/// New application state at a verified boundary. References must already be durable before
/// the executor atomically advances the cursor and changed effect evidence.
pub struct SessionContinuationDraft {
    pub state: JournalValueRef,
    pub application: JournalValueRef,
    pub effects: Vec<SessionEffectRecord>,
}

pub(crate) type CheckpointWriter = Box<
    dyn FnOnce(
            SharedStore,
            ExecutionOwner,
        ) -> BoxFuture<'static, StoreResult<SessionContinuationDraft>>
        + Send,
>;

pub(crate) type StateReader = Box<
    dyn FnOnce(SharedStore, String) -> BoxFuture<'static, StoreResult<PreparedSessionResume>>
        + Send,
>;

pub(crate) struct StateReadRequest {
    pub read: std::sync::Weak<Mutex<Option<StateReader>>>,
    pub reply: oneshot::Sender<StoreResult<PreparedSessionResume>>,
}

pub(crate) struct CheckpointRequest {
    // The suspended body owns the writer. Its captures can include inbox/context handles;
    // storing them strongly in RunState would keep the whole session alive after cancellation.
    pub write: std::sync::Weak<Mutex<Option<CheckpointWriter>>>,
    pub reply: oneshot::Sender<StoreResult<()>>,
}

pub(crate) struct ContinuationRuntime {
    pub revision: u64,
    pub resume: Option<PreparedSessionResume>,
    pub checkpoint: Option<CheckpointRequest>,
    pub reads: VecDeque<StateReadRequest>,
    pub current: Option<SessionResume>,
}

impl WorkflowCtx {
    /// References from the latest committed Session boundary, scoped to this executing owner.
    pub fn session_checkpoint_refs(&self) -> Option<SessionResume> {
        self.state
            .lock()
            .session_continuation
            .as_ref()?
            .current
            .clone()
    }

    /// Resolve immutable native state outside body polling, without adding a replay step or
    /// copying its resolved body into a journal. This is for trusted Session codecs only;
    /// callers must read verified content references and must not invoke external effects.
    pub async fn read_session_state<T, F, Fut>(&self, read: F) -> StoreResult<T>
    where
        T: Any + Send + Sync + Clone,
        F: FnOnce(SharedStore, String) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = StoreResult<T>> + Send + 'static,
    {
        let (reply, receive) = oneshot::channel();
        let reader: Arc<Mutex<Option<StateReader>>> =
            Arc::new(Mutex::new(Some(Box::new(move |store, run_id| {
                Box::pin(async move {
                    Ok(Arc::new(read(store, run_id).await?) as PreparedSessionResume)
                })
            }))));
        {
            let mut state = self.state.lock();
            let runtime = state
                .session_continuation
                .as_mut()
                .ok_or(WorldError::ExecutionFencingUnsupported)?;
            runtime.reads.push_back(StateReadRequest {
                read: Arc::downgrade(&reader),
                reply,
            });
        }
        let outcome = receive.await;
        drop(reader);
        let value = outcome
            .map_err(|_| WorldError::Storage("Session state read was interrupted".into()))??;
        value
            .downcast::<T>()
            .map(|value| (*value).clone())
            .map_err(|_| {
                WorldError::Storage("Session state codec returned a different type".into())
            })
    }

    /// Returns state hydrated from the authoritative cursor before the body started.
    pub fn session_resume<T: Any + Send + Sync>(&self) -> Option<Arc<T>> {
        self.state
            .lock()
            .session_continuation
            .as_ref()?
            .resume
            .clone()?
            .downcast()
            .ok()
    }

    /// Commits a native Session boundary. The writer runs outside body polling with the exact
    /// execution owner; it must not invoke an external effect. Its immutable content and the
    /// executor position become visible through one cursor transaction.
    pub async fn checkpoint_session<F, Fut>(&self, write: F) -> Result<(), WorkflowError>
    where
        F: FnOnce(SharedStore, ExecutionOwner) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = StoreResult<SessionContinuationDraft>> + Send + 'static,
    {
        let (reply, receive) = oneshot::channel();
        let writer: Arc<Mutex<Option<CheckpointWriter>>> =
            Arc::new(Mutex::new(Some(Box::new(move |store, owner| {
                Box::pin(write(store, owner))
            }))));
        {
            let mut state = self.state.lock();
            let runtime = state.session_continuation.as_mut().ok_or_else(|| {
                WorkflowError::failed("This workflow does not support Session continuations.")
            })?;
            if runtime.checkpoint.is_some() {
                return Err(WorkflowError::failed(
                    "A Session continuation is already being saved.",
                ));
            }
            runtime.checkpoint = Some(CheckpointRequest {
                write: Arc::downgrade(&writer),
                reply,
            });
        }
        let outcome = receive.await;
        drop(writer);
        outcome
            .map_err(|_| WorkflowError::failed("Session continuation was interrupted."))?
            .map_err(|error| WorkflowError::failed(error.to_string()))
    }
}

// These are private native records, deliberately separate from caller-deserializable hook
// payloads. Loading them is possible only through the owned cursor and verified content store.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedPayload {
    payload: JsonValue,
    event_id: String,
    hook_metadata: Option<JsonValue>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedHook {
    id: String,
    token: String,
    metadata: Option<JsonValue>,
    purpose: Option<HookPurpose>,
    is_system: bool,
    is_webhook: bool,
    retention_until: Option<DateTime<Utc>>,
    payloads: Vec<SavedPayload>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExecutionContinuation {
    version: u32,
    run_id: String,
    workflow_name: String,
    pub after_event: u64,
    mint: u64,
    clock: DateTime<Utc>,
    random_counter: u64,
    hooks: Vec<SavedHook>,
    pub application: JournalValueRef,
}

impl ExecutionContinuation {
    pub fn capture(
        state: &RunState,
        after_event: u64,
        application: JournalValueRef,
    ) -> StoreResult<Self> {
        let mut hooks = Vec::new();
        for (id, op) in &state.ops {
            match op {
                Op::Step(step) if step.body.is_none() && step.outcome.is_none() => {}
                Op::Attr(attr) if attr.created => {}
                Op::Wait(wait) if wait.completed => {}
                Op::Hook(hook)
                    if hook.disposed_in_log
                        || (hook.dispose_requested
                            && matches!(hook.registration, Some(Some(_)))) => {}
                Op::Hook(hook)
                    if hook.created
                        && hook.registration == Some(None)
                        && !hook.dispose_requested =>
                {
                    hooks.push(SavedHook {
                        id: id.clone(),
                        token: hook.token.clone(),
                        metadata: hook.metadata.clone(),
                        purpose: hook.purpose,
                        is_system: hook.is_system,
                        is_webhook: hook.is_webhook,
                        retention_until: hook.retention_until,
                        payloads: hook
                            .payloads
                            .iter()
                            .map(|value| SavedPayload {
                                payload: value.payload.clone(),
                                event_id: value.event_id.clone(),
                                hook_metadata: value.hook_metadata.clone(),
                            })
                            .collect(),
                    });
                }
                // The application must select an explicit phase after all effect results have
                // been consumed. Dropping an in-flight operation would invent its outcome.
                _ => {
                    return Err(WorldError::InvalidRequest(
                        "Session continuation requires a settled operation boundary".into(),
                    ));
                }
            }
        }
        if state.cancelled || hooks.len() > 256 {
            return Err(WorldError::InvalidRequest(
                "Invalid Session continuation boundary".into(),
            ));
        }
        Ok(Self {
            version: 2,
            run_id: state.run_id.clone(),
            workflow_name: state.workflow_name.clone(),
            after_event,
            mint: state.mint,
            clock: state.clock,
            random_counter: state.random_counter,
            hooks,
            application,
        })
    }

    pub fn validate(&self, run_id: &str, workflow_name: &str, event_count: u64) -> StoreResult<()> {
        if self.version != 2
            || self.run_id != run_id
            || self.workflow_name != workflow_name
            || self.after_event > event_count
            || self.hooks.len() > 256
        {
            return Err(WorldError::Storage(
                "The saved Session continuation could not be verified".into(),
            ));
        }
        self.application.identity()?;
        let mut ids = std::collections::BTreeSet::new();
        let mut tokens = std::collections::BTreeSet::new();
        for hook in &self.hooks {
            if hook.id.is_empty()
                || hook.token.is_empty()
                || !ids.insert(&hook.id)
                || !tokens.insert(&hook.token)
                || hook.payloads.iter().any(|value| value.event_id.is_empty())
            {
                return Err(WorldError::Storage(
                    "Invalid saved Session hook identity".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn restore(self, state: &mut RunState) {
        state.mint = self.mint;
        state.clock = self.clock;
        state.random_counter = self.random_counter;
        state.ops.clear();
        // Keep capabilities found in the unread suffix: generated hook tokens must still
        // replay exactly if that hook was created after the last saved boundary.
        for hook in self.hooks {
            state
                .recorded_hook_tokens
                .insert(hook.id.clone(), hook.token.clone());
            state.ops.insert(
                hook.id,
                Op::Hook(HookOp {
                    token: hook.token,
                    metadata: hook.metadata,
                    purpose: hook.purpose,
                    is_system: hook.is_system,
                    is_webhook: hook.is_webhook,
                    retention_until: hook.retention_until,
                    created: true,
                    materializing: false,
                    registration: Some(None),
                    payloads: hook
                        .payloads
                        .into_iter()
                        .map(|value| ReceivedHookPayload {
                            payload: value.payload,
                            event_id: value.event_id,
                            hook_metadata: value.hook_metadata,
                        })
                        .collect::<VecDeque<_>>(),
                    dispose_requested: false,
                    disposed_in_log: false,
                    disposing: false,
                    waker: None,
                }),
            );
        }
    }

    /// Discard completed operations without replacing active handles or their wake registrations.
    pub fn retain_active(state: &mut RunState) {
        state.ops.retain(|_, op| {
            matches!(op, Op::Hook(hook)
            if hook.created && hook.registration == Some(None) && !hook.dispose_requested)
        });
        state
            .recorded_hook_tokens
            .extend(state.ops.iter().filter_map(|(id, op)| match op {
                Op::Hook(hook) => Some((id.clone(), hook.token.clone())),
                _ => None,
            }));
    }
}
