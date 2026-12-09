//! Schema-2 Session checkpoints carry metadata and an immutable history root separately.
use adam_workflow::{ExecutionOwner, JournalValueRef, WorldStore};
use serde::{Deserialize, Serialize};

use crate::durable_session_store::{DurableSessionState, read_durable_session};
use crate::error::{SessionError, SessionResult};

use super::history_store::{HistoryRoot, hydrate_history, persist_history};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    version: u32,
    metadata: DurableSessionState,
    history: Option<HistoryRoot>,
}

fn invalid() -> SessionError {
    SessionError::message("The saved conversation checkpoint could not be verified.")
}

/// Persists only current metadata and changed history, returning the cursor's state reference.
pub async fn persist_checkpoint(
    store: &dyn WorldStore,
    owner: &ExecutionOwner,
    state: &DurableSessionState,
) -> SessionResult<JournalValueRef> {
    let session = read_durable_session(state)?;
    if state.session_id != owner.lease.run_id || session.session_id != state.session_id {
        return Err(invalid());
    }
    let history = persist_history(store, &state.session_id, owner, &session.history).await?;
    let mut metadata = state.clone();
    metadata.snapshot.session.history = Default::default();
    Ok(store
        .put_journal_value_owned(
            &state.session_id,
            serde_json::to_value(Checkpoint {
                version: 2,
                metadata,
                history,
            })?,
            owner,
        )
        .await?)
}

/// Resolves the selected execution checkpoint. Full historical audit is a separate operation.
pub async fn hydrate_checkpoint(
    store: &dyn WorldStore,
    run_id: &str,
    reference: &JournalValueRef,
) -> SessionResult<DurableSessionState> {
    let checkpoint: Checkpoint =
        serde_json::from_value(store.get_journal_value(run_id, reference).await?)
            .map_err(|_| invalid())?;
    if checkpoint.version != 2
        || checkpoint.metadata.session_id != run_id
        || checkpoint.metadata.snapshot.session.session_id != run_id
        || !checkpoint.metadata.snapshot.session.history.is_empty()
    {
        return Err(invalid());
    }
    read_durable_session(&checkpoint.metadata)?;
    let mut state = checkpoint.metadata;
    state.snapshot.session.history =
        hydrate_history(store, run_id, checkpoint.history.as_ref()).await?;
    Ok(state)
}
