//! Native turn-step framing carries the current state reference, never its history snapshot.
use adam_protocol::{JsonObject, JsonValue};
use adam_workflow::{JournalValueRef, StepCtx, WorkflowCtx, WorldStore};
use serde::{Deserialize, Serialize};

use super::turn_step_types::{
    DurableStepResult, TurnStepInput, TurnStepJournalInput, TurnStepPayload,
};
use crate::error::{SessionError, SessionResult};

const INPUT_FORMAT: &str = "session-turn-input-v2";
const RESULT_FORMAT: &str = "session-turn-result-v2";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NativeResult {
    format: String,
    session_id: String,
    /// Exact current metadata for publication checks; history is resolved only for execution.
    metadata: DurableStepResult,
    state: JournalValueRef,
    background_state: Option<JournalValueRef>,
    /// Explicitly records the original requester, including anonymous, for each blocking call.
    /// A publication fold must not recover authority from a later caller or truncated history.
    requesters: std::collections::BTreeMap<String, Option<adam_protocol::SessionAuthContext>>,
}

fn native_result(value: &JsonValue, run_id: Option<&str>) -> SessionResult<NativeResult> {
    let native: NativeResult = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    if native.format != RESULT_FORMAT
        || native.session_id.is_empty()
        || run_id.is_some_and(|run| run != native.session_id)
        || native.metadata.fields.session_state.session_id != native.session_id
        || !native
            .metadata
            .fields
            .session_state
            .snapshot
            .session
            .history
            .is_empty()
        || native.background_state.is_some()
            != native.metadata.fields.background_task_state.is_some()
        || native
            .metadata
            .fields
            .background_task_state
            .as_ref()
            .is_some_and(|state| {
                state.session_id != native.session_id || !state.snapshot.session.history.is_empty()
            })
    {
        return Err(invalid());
    }
    native.state.identity()?;
    if let Some(reference) = &native.background_state {
        reference.identity()?;
    }
    Ok(native)
}

pub(crate) fn has_native_input(value: &JsonValue) -> bool {
    value.get("format").and_then(JsonValue::as_str) == Some(INPUT_FORMAT)
}

pub(crate) async fn encode_result(
    step: &StepCtx,
    result: &DurableStepResult,
    native: bool,
) -> SessionResult<JsonValue> {
    if !native {
        return Ok(serde_json::to_value(result)?);
    }
    let owner = step
        .owner
        .as_ref()
        .ok_or(adam_workflow::WorldError::ExecutionFencingUnsupported)?;
    let store = step.engine().store();
    let state = super::checkpoint_store::persist_checkpoint(
        store.as_ref(),
        owner,
        &result.fields.session_state,
    )
    .await?;
    let background_state = match &result.fields.background_task_state {
        Some(state) => {
            Some(super::checkpoint_store::persist_checkpoint(store.as_ref(), owner, state).await?)
        }
        None => None,
    };
    let mut requesters = std::collections::BTreeMap::new();
    let snapshot = &result.fields.session_state;
    if let Some(batch) =
        adam_harness::coordination::get_pending_coordination_batch(snapshot.session_state())
    {
        for task in batch.tasks {
            let requester = match adam_harness::approval_tool_bindings::approved_call_requester(
                snapshot.session_state(),
                &snapshot.snapshot.session.history,
                &task.call_id,
            )? {
                Some(requester) => requester,
                None => result
                    .fields
                    .serialized_context
                    .get(adam_context::keys::AUTH_KEY.name())
                    .cloned()
                    .map(serde_json::from_value::<Option<adam_protocol::SessionAuthContext>>)
                    .transpose()?
                    .flatten(),
            };
            requesters.insert(task.call_id, requester);
        }
    }
    let mut metadata = result.clone();
    metadata
        .fields
        .session_state
        .snapshot
        .session
        .history
        .clear();
    if let Some(state) = &mut metadata.fields.background_task_state {
        state.snapshot.session.history.clear();
    }
    Ok(serde_json::to_value(NativeResult {
        format: RESULT_FORMAT.into(),
        session_id: step.run_id.clone(),
        metadata,
        state,
        background_state,
        requesters,
    })?)
}

/// Publication metadata is not a model checkpoint. In schema 2 its history is intentionally
/// absent; a consumer needing the conversation must use `decode_result` instead.
pub(crate) fn result_metadata(value: &JsonValue) -> SessionResult<DurableStepResult> {
    if value.get("format").is_some() {
        Ok(native_result(value, None)?.metadata)
    } else {
        Ok(serde_json::from_value(value.clone())?)
    }
}

pub(crate) fn recorded_requester(
    value: &JsonValue,
    call_id: &str,
) -> SessionResult<Option<Option<adam_protocol::SessionAuthContext>>> {
    if value.get("format").is_none() {
        return Ok(None);
    }
    let native = native_result(value, None)?;
    Ok(Some(
        native
            .requesters
            .get(call_id)
            .cloned()
            .ok_or_else(invalid)?,
    ))
}

pub(crate) fn validate_result(value: &JsonValue, run_id: &str) -> SessionResult<()> {
    if value.get("format").is_some() {
        native_result(value, Some(run_id))?;
    } else if result_metadata(value)?.fields.session_state.session_id != run_id {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) async fn decode_result(
    store: &dyn WorldStore,
    run_id: &str,
    value: JsonValue,
) -> SessionResult<DurableStepResult> {
    if value.get("format").is_none() {
        validate_result(&value, run_id)?;
        return Ok(serde_json::from_value(value)?);
    }
    let native = native_result(&value, Some(run_id))?;
    let state = super::checkpoint_store::hydrate_checkpoint(store, run_id, &native.state).await?;
    let mut metadata = state.clone();
    metadata.snapshot.session.history.clear();
    if metadata != native.metadata.fields.session_state {
        return Err(invalid());
    }
    let background_state = match native.background_state {
        Some(reference) => {
            let state =
                super::checkpoint_store::hydrate_checkpoint(store, run_id, &reference).await?;
            let mut metadata = state.clone();
            metadata.snapshot.session.history.clear();
            if Some(metadata) != native.metadata.fields.background_task_state {
                return Err(invalid());
            }
            Some(state)
        }
        None => None,
    };
    let mut result = native.metadata;
    result.fields.session_state = state;
    result.fields.background_task_state = background_state;
    Ok(result)
}

/// Reads a saved turn step result as the session itself does, in every form it still accepts.
/// Tests that inspect a journal use this, so the saved form can change without them.
#[cfg(feature = "test-seams")]
pub async fn read_saved_result_for_test(
    store: &dyn WorldStore,
    run_id: &str,
    value: JsonValue,
) -> SessionResult<DurableStepResult> {
    decode_result(store, run_id, value).await
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NativeInput {
    format: String,
    session_id: String,
    session_state: JournalValueRef,
    history_messages: usize,
    serialized_context: JsonObject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input: Option<TurnStepPayload>,
}

pub(crate) struct InputDescriptor {
    pub session_id: String,
    pub history_messages: usize,
    pub input: Option<TurnStepPayload>,
}

pub(crate) fn encode_input(ctx: &WorkflowCtx, input: &TurnStepInput) -> SessionResult<JsonValue> {
    let Some(saved) = ctx.session_checkpoint_refs() else {
        return Ok(serde_json::to_value(TurnStepJournalInput::from(input))?);
    };
    if input.session_state.session_id != ctx.run_id() {
        return Err(invalid());
    }
    Ok(serde_json::to_value(NativeInput {
        format: INPUT_FORMAT.into(),
        session_id: input.session_state.session_id.clone(),
        session_state: saved.state,
        history_messages: input.session_state.snapshot.session.history.len(),
        serialized_context: input.serialized_context.clone(),
        input: input.input.clone(),
    })?)
}

/// Publication needs delivery selectors and whether this turn has a predecessor. Those facts
/// are bound by the native step input; reading them never resolves historical messages.
pub(crate) fn input_descriptor(input: &JsonValue) -> SessionResult<InputDescriptor> {
    if input.get("format").is_some() {
        let native: NativeInput = serde_json::from_value(input.clone()).map_err(|_| invalid())?;
        if native.format != INPUT_FORMAT || native.session_id.is_empty() {
            return Err(invalid());
        }
        native.session_state.identity()?;
        Ok(InputDescriptor {
            session_id: native.session_id,
            history_messages: native.history_messages,
            input: native.input,
        })
    } else {
        let legacy: TurnStepJournalInput = serde_json::from_value(input.clone())?;
        Ok(InputDescriptor {
            session_id: legacy.session_state.session_id,
            history_messages: legacy.session_state.snapshot.session.history.len(),
            input: legacy.input,
        })
    }
}

fn invalid() -> SessionError {
    SessionError::message("The saved turn input could not be verified.")
}
