//! Explicit execution state for a Session at its next turn-step boundary.
use std::sync::Arc;

use adam_protocol::{JsonObject, TurnCaller};
use adam_workflow::{
    Engine, PreparedSessionResume, SessionContinuationDraft, SessionResume, WorkflowCtx, WorldError,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::input_queue::{QueueCheckpoint, SessionInputQueue};
use super::state_cursor::SessionStateCursor;
use super::timeout_control::TimeoutCheckpoint;
use super::turn::{ActiveTurn, TurnCheckpoint};
use super::turn_step_types::TurnStepPayload;
use crate::durable_session_store::DurableSessionState;
use crate::error::{SessionError, SessionResult};
use crate::session_inbox::SessionInbox;
use crate::session_inbox::inbox::InboxCheckpoint;

/// The outer program's continuation around an active turn. Process-local callbacks and
/// subscriptions are reconstructed from this state, never serialized as executable code.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProgramCheckpoint {
    pub caller: Option<TurnCaller>,
    pub turn_id: Option<String>,
    pub timeout: Option<TimeoutCheckpoint>,
    pub turn_index: u64,
    pub opening_turn_id: String,
}

#[derive(Clone, Default)]
pub(crate) struct ContinuationScope(Arc<Mutex<Option<ProgramCheckpoint>>>);

impl ContinuationScope {
    pub fn update(&self, value: ProgramCheckpoint) {
        *self.0.lock() = Some(value);
    }
    fn current(&self) -> SessionResult<ProgramCheckpoint> {
        self.0.lock().clone().ok_or_else(|| {
            SessionError::message("The active conversation has no saved program position.")
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionContinuation {
    version: u32,
    pub program: ProgramCheckpoint,
    pub serialized_context: JsonObject,
    pub queue: QueueCheckpoint,
    pub inbox: InboxCheckpoint,
    pub turn: TurnCheckpoint,
    pub payload: Option<TurnStepPayload>,
}

pub(crate) struct PreparedSession {
    pub state: DurableSessionState,
    pub continuation: SessionContinuation,
}

pub(crate) async fn prepare_resume(
    engine: Arc<Engine>,
    run_id: String,
    resume: SessionResume,
) -> Result<PreparedSessionResume, WorldError> {
    let continuation: SessionContinuation = serde_json::from_value(
        engine
            .store()
            .get_journal_value(&run_id, &resume.application)
            .await?,
    )
    .map_err(|error| WorldError::Storage(error.to_string()))?;
    if continuation.version != 2 {
        return Err(WorldError::Storage(
            "This conversation continuation requires a newer worker.".into(),
        ));
    }
    let state = super::checkpoint_store::hydrate_checkpoint(
        engine.store().as_ref(),
        &run_id,
        &resume.state,
    )
    .await
    .map_err(|error| WorldError::Storage(error.to_string()))?;
    Ok(Arc::new(PreparedSession {
        state,
        continuation,
    }))
}

/// The writer observes shared inbox and turn signals at the executor's settled boundary. It
/// runs outside body polling, so no event can land between those observations and the cursor.
pub(crate) async fn checkpoint_turn(
    ctx: &WorkflowCtx,
    cursor: &SessionStateCursor,
    queue: &SessionInputQueue,
    inbox: &SessionInbox,
    turn: Arc<ActiveTurn>,
    payload: Option<TurnStepPayload>,
) -> SessionResult<()> {
    let Some(scope) = cursor.continuation() else {
        return Ok(());
    };
    let program = scope.current()?;
    let state = cursor.session_state().clone();
    let serialized_context = cursor.serialized_context().clone();
    let queue = queue.checkpoint();
    let inbox = inbox.clone();
    ctx.checkpoint_session(move |store, owner| async move {
        if store.load_session_cursor(&owner.lease.run_id).await?.is_none() {
            crate::inline_completion::verify_legacy_boundary(store.clone(), &owner.lease.run_id)
                .await.map_err(|_| WorldError::Storage("The interrupted request has an unconfirmed earlier operation. Ask an administrator to check it before continuing.".into()))?;
        }
        let saved = SessionContinuation {
            version: 2,
            program,
            serialized_context,
            queue,
            inbox: inbox.checkpoint().map_err(storage)?,
            turn: turn.checkpoint(),
            payload,
        };
        let state = super::checkpoint_store::persist_checkpoint(store.as_ref(), &owner, &state)
            .await
            .map_err(storage)?;
        let application = store
            .put_journal_value_owned(
                &owner.lease.run_id,
                serde_json::to_value(saved)
                    .map_err(|error| WorldError::Storage(error.to_string()))?,
                &owner,
            )
            .await?;
        Ok(SessionContinuationDraft {
            state,
            application,
            effects: vec![],
        })
    })
    .await?;
    Ok(())
}

fn storage(error: SessionError) -> WorldError {
    WorldError::Storage(error.to_string())
}
