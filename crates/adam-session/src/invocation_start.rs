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
