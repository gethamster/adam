//! Atomic invocation submission uses the workflow store's unique run identity. No process
//! mutex or separate reservation record can strand work between reservation and enqueue.

use adam_channel::invocation::{
    INVOCATION_OWNER_ATTRIBUTE, INVOCATION_REQUEST_ATTRIBUTE, INVOCATION_TOKEN_ATTRIBUTE,
    InvocationStartError, idempotent_invocation_run_id,
};
use adam_channel::runtime::{ExternalInvocation, RunInput};
use adam_workflow::{Engine, WorldError};

use crate::error::{SessionError, SessionResult};

pub(crate) fn submission_run_id(input: &RunInput) -> Option<String> {
    let metadata = input.external_invocation.as_ref()?;
    metadata.request_fingerprint.as_ref()?;
    Some(idempotent_invocation_run_id(
        input.continuation_token.as_deref()?,
    ))
}

/// Return an existing submission only after checking its immutable owner, local token, and
/// request. Expired records remain tombstones: replay never starts the same work again.
pub(crate) async fn recover_submission(
    engine: &Engine,
    run_id: &str,
    metadata: &ExternalInvocation,
) -> SessionResult<Option<String>> {
    let run = match engine.store().get_run(run_id).await {
        Ok(run) => run,
        Err(WorldError::RunNotFound(_)) => return Ok(None),
        Err(WorldError::RunExpired(_)) => return Err(start_error(InvocationStartError::Expired)),
        Err(error) => return Err(error.into()),
    };
    let matches = run.attributes.get(INVOCATION_OWNER_ATTRIBUTE) == Some(&metadata.owner_key)
        && run.attributes.get(INVOCATION_TOKEN_ATTRIBUTE) == Some(&metadata.continuation_token)
        && run.attributes.get(INVOCATION_REQUEST_ATTRIBUTE)
            == metadata.request_fingerprint.as_ref();
    if !matches {
        return Err(start_error(InvocationStartError::Conflict));
    }
    Ok(Some(run.run_id))
}

fn start_error(error: InvocationStartError) -> SessionError {
    SessionError::Other(Box::new(error))
}

/// Internal local starts share the engine's immutable run identity, not external credentials.
pub(crate) async fn recover_local_start(
    engine: &Engine,
    input: &RunInput,
) -> SessionResult<Option<String>> {
    let Some(allowance) = &input.input.local_allowance else {
        return Ok(None);
    };
    if input
        .parent
        .as_ref()
        .map(|parent| parent.session_id.as_str())
        != Some(allowance.identity.parent_session_id.as_str())
    {
        return Err(SessionError::message(
            "Local start allowance does not match its immutable parent lineage.",
        ));
    }
    let run = match engine
        .store()
        .get_run(&allowance.identity.child_session_id)
        .await
    {
        Ok(run) => run,
        Err(WorldError::RunNotFound(_)) => return Ok(None),
        Err(WorldError::RunExpired(_)) => {
            return Err(SessionError::message(
                "The original local start identity expired; it cannot be reused.",
            ));
        }
        Err(error) => return Err(error.into()),
    };
    let original: crate::session::entry_input::WorkflowEntryInput =
        serde_json::from_value(run.input)?;
    let expected = crate::session::entry_input::WorkflowEntryMessage {
        local_allowance: Some(allowance.clone()),
        message: input.input.message.clone(),
        context: input.input.context.clone(),
        output_schema: input.input.output_schema.clone(),
        state: input.input.state.clone(),
        client_context: input.input.client_context.clone(),
    };
    if original.input != expected || original.limits != input.limits {
        return Err(SessionError::message(
            "Conflicting immutable input or grant for a local child start.",
        ));
    }
    Ok(Some(run.run_id))
}
