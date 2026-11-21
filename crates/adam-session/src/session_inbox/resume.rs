//! Resuming the current owner of a session address (`execution/session-inbox/resume.ts`).
//!
//! adam has no legacy-session driver and no deployment handoff, so the retry window eve needs
//! while an address is briefly unowned is gone: an address is either owned or the session is.

use adam_protocol::JsonValue;
use adam_workflow::{Engine, Hook, HookPurpose, WorldError};

use crate::error::{SessionError, SessionResult};
use crate::session_inbox::address::{
    SESSION_INBOX_SESSION_ID_METADATA_KEY, SessionInboxAddress, is_session_inbox_address,
    session_command_hook_token, session_inbox_hook_token,
};

/// The owner a command was accepted by.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResumedSessionInboxHook {
    pub owner_run_id: String,
    pub session_id: String,
    /// Present only when actual registered hook metadata proves the acknowledged session.
    pub receipt: Option<adam_protocol::AcceptedDeliveryReceipt>,
    /// Logical address used before the ordinary ID inbox was registered.
    pub start_address: Option<String>,
}

/// Either addressing form accepted by the ingress: an opaque continuation token or an exact
/// session id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionAddress {
    Token(String),
    Session(SessionInboxAddress),
}

impl SessionAddress {
    pub fn session(session_id: impl Into<String>) -> Self {
        SessionAddress::Session(SessionInboxAddress {
            session_id: session_id.into(),
        })
    }
    /// The logical inbox token for this address.
    pub fn logical_token(&self) -> SessionResult<String> {
        match self {
            SessionAddress::Token(token) => Ok(token.clone()),
            SessionAddress::Session(address) => {
                let value = serde_json::to_value(address)?;
                if !is_session_inbox_address(&value) {
                    return Err(SessionError::message(
                        "Session inbox target has an invalid address.",
                    ));
                }
                Ok(session_command_hook_token(&address.session_id))
            }
        }
    }
    pub fn session_id(&self) -> Option<&str> {
        match self {
            SessionAddress::Token(_) => None,
            SessionAddress::Session(address) => Some(&address.session_id),
        }
    }
}

/// Resumes the current owner of `address` with `command`.
pub async fn resume_session_inbox(
    engine: &Engine,
    address: &SessionAddress,
    command: JsonValue,
) -> SessionResult<ResumedSessionInboxHook> {
    resume_session_inbox_projected(engine, address, command, None).await
}

/// Validated routing data only. Current hook, run and caller admission remain live checks.
/// Never serialize this descriptor as a permission or share it across Runtime/Engine instances.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SessionInboxOwner {
    pub run_id: String,
    pub hook_id: String,
    pub token: String,
    pub session_id: String,
    pub start_address: Option<String>,
}

async fn resolve_session_inbox_hook(
    engine: &Engine,
    address: &SessionAddress,
) -> SessionResult<(Hook, Option<String>)> {
    let physical = session_inbox_hook_token(&address.logical_token()?);
    let resolved = engine.get_hook_by_token(&physical).await;
    let initial_owner = match &resolved {
        Ok(hook) if hook.hook_id == adam_workflow::start_hook_id(&hook.run_id) => {
            Some(address.session_id().unwrap_or(&hook.run_id).to_string())
        }
        Err(WorldError::HookNotFound(_)) => address.session_id().map(str::to_string),
        _ => None,
    };
    let (hook, start_address) = if let Some(session_id) = initial_owner {
        let hook = resolve_session_start_hook(engine, &session_id).await?;
        if let Ok(resolved) = &resolved
            && (resolved.hook_id != hook.hook_id || resolved.token != hook.token)
        {
            return Err(SessionError::HookNotFound(physical));
        }
        let logical = hook
            .token
            .strip_prefix("eve:inbox:v1:")
            .filter(|token| !token.is_empty())
            .ok_or_else(|| SessionError::HookNotFound(physical.clone()))?
            .to_owned();
        (hook, Some(logical))
    } else {
        (
            resolved.map_err(|error| map_hook_error(error, &physical))?,
            None,
        )
    };
    Ok((hook, start_address))
}

pub(crate) async fn resolve_session_inbox_owner(
    engine: &Engine,
    address: &SessionAddress,
) -> SessionResult<SessionInboxOwner> {
    let physical = session_inbox_hook_token(&address.logical_token()?);
    let (hook, start_address) = resolve_session_inbox_hook(engine, address).await?;
    let session_id = require_session_id(hook.metadata.as_ref())?;
    if hook.purpose != Some(HookPurpose::SessionInbox)
        || !hook.is_system
        || hook.is_webhook
        || hook.disposed
        || address
            .session_id()
            .is_some_and(|expected| expected != session_id)
    {
        return Err(SessionError::HookNotFound(physical));
    }
    Ok(SessionInboxOwner {
        run_id: hook.run_id,
        hook_id: hook.hook_id,
        token: hook.token,
        session_id,
        start_address,
    })
}

/// Rechecks the actual registered hook before the write-capable API is invoked. This is the
/// only point at which a cache refusal can be treated as a proved read-only stale route.
pub(crate) async fn validate_session_inbox_owner(
    engine: &Engine,
    address: &SessionAddress,
    owner: &SessionInboxOwner,
) -> SessionResult<()> {
    let hook = engine
        .store()
        .get_hook(&owner.hook_id)
        .await
        .map_err(|error| map_hook_error(error, &owner.token))?;
    if hook.run_id != owner.run_id
        || hook.hook_id != owner.hook_id
        || hook.token != owner.token
        || hook.disposed
        || hook.purpose != Some(HookPurpose::SessionInbox)
        || !hook.is_system
        || hook.is_webhook
        || require_session_id(hook.metadata.as_ref()).ok().as_deref()
            != Some(owner.session_id.as_str())
        || address
            .session_id()
            .is_some_and(|expected| expected != owner.session_id)
    {
        return Err(SessionError::HookNotFound(owner.token.clone()));
    }
    Ok(())
}

// Existing no-ID low-level API: metadata laziness/accepted-identity errors remain compatible.
// Its unbound routing data is never inserted into the Runtime's validated descriptor cache.
pub(crate) async fn resume_session_inbox_projected(
    engine: &Engine,
    address: &SessionAddress,
    command: JsonValue,
    projection: Option<adam_workflow::SessionIngressProjection>,
) -> SessionResult<ResumedSessionInboxHook> {
    let physical = session_inbox_hook_token(&address.logical_token()?);
    let (hook, start_address) = resolve_session_inbox_hook(engine, address).await?;
    let resumed = match projection {
        Some(projection) => {
            engine
                .resume_session_publication(
                    &hook.run_id,
                    &hook.hook_id,
                    &hook.token,
                    command,
                    projection,
                )
                .await
        }
        None if start_address.is_some() => {
            engine
                .resume_hook_by_id_for_purpose(
                    &hook.run_id,
                    &hook.hook_id,
                    &hook.token,
                    command,
                    HookPurpose::SessionInbox,
                )
                .await
        }
        None => engine.resume_hook(&hook.token, command).await,
    }
    .map_err(|error| map_hook_error(error, &physical))?;
    let session_id = match address.session_id() {
        Some(session_id) => session_id.to_string(),
        None => require_session_id(resumed.metadata.as_ref()).map_err(|_| {
            SessionError::message(
                "Session command accepted, but its session identity could not be resolved.",
            )
        })?,
    };
    let receipt = require_session_id(resumed.metadata.as_ref())
        .ok()
        .and_then(|actual| {
            if address
                .session_id()
                .is_some_and(|expected| expected != actual)
            {
                return None;
            }
            adam_protocol::AcceptedDeliveryReceipt::new(actual, resumed.event.event_id)
        });
    Ok(ResumedSessionInboxHook {
        owner_run_id: resumed.run_id,
        session_id,
        receipt,
        start_address,
    })
}

/// Writes only the exact descriptor used by preflight. After entering the Engine call every
/// failure is a possibly write-stage failure, including custom stores' typed HookNotFound.
/// Never turn it into token fallback, new-owner resolution, automatic retry or creation.
pub(crate) async fn resume_session_inbox_owner(
    engine: &Engine,
    address: &SessionAddress,
    owner: &SessionInboxOwner,
    command: JsonValue,
    projection: Option<adam_workflow::SessionIngressProjection>,
    resume_id: Option<String>,
) -> SessionResult<ResumedSessionInboxHook> {
    if address
        .session_id()
        .is_some_and(|expected| expected != owner.session_id)
    {
        return Err(SessionError::HookNotFound(owner.token.clone()));
    }
    let resumed = match projection {
        Some(projection) => {
            engine
                .resume_session_publication_with_id(
                    &owner.run_id,
                    &owner.hook_id,
                    &owner.token,
                    command,
                    projection,
                    resume_id,
                )
                .await
        }
        None => {
            engine
                .resume_hook_by_id_for_purpose_with_id(
                    &owner.run_id,
                    &owner.hook_id,
                    &owner.token,
                    command,
                    HookPurpose::SessionInbox,
                    resume_id,
                )
                .await
        }
    }
    .map_err(SessionError::from)?;
    if resumed.run_id != owner.run_id
        || resumed.hook_id != owner.hook_id
        || resumed.token != owner.token
        || require_session_id(resumed.metadata.as_ref())
            .ok()
            .as_deref()
            != Some(owner.session_id.as_str())
    {
        return Err(SessionError::message(
            "Session command accepted, but its pinned session identity could not be verified.",
        ));
    }
    let receipt = adam_protocol::AcceptedDeliveryReceipt::new(
        owner.session_id.clone(),
        resumed.event.event_id,
    )
    .ok_or_else(|| {
        SessionError::message(
            "Session command accepted, but its acknowledgement could not be verified.",
        )
    })?;
    Ok(ResumedSessionInboxHook {
        owner_run_id: resumed.run_id,
        session_id: owner.session_id.clone(),
        receipt: Some(receipt),
        start_address: owner.start_address.clone(),
    })
}

/// Resolves only the exact run-bound initial session hook, including before worker boot.
pub async fn resolve_session_start_hook(engine: &Engine, session_id: &str) -> SessionResult<Hook> {
    let id = adam_workflow::start_hook_id(session_id);
    let hook = engine
        .store()
        .get_hook(&id)
        .await
        .map_err(|error| map_hook_error(error, &id))?;
    if hook.run_id != session_id
        || hook.purpose != Some(HookPurpose::SessionInbox)
        || !hook.is_system
        || hook.is_webhook
        || hook
            .token
            .strip_prefix("eve:inbox:v1:")
            .is_none_or(|token| token.is_empty())
        || require_session_id(hook.metadata.as_ref()).ok().as_deref() != Some(session_id)
    {
        return Err(SessionError::HookNotFound(id));
    }
    let run = engine
        .store()
        .get_run(session_id)
        .await
        .map_err(|error| map_hook_error(error, &id))?;
    if run.is_terminal()
        || run.workflow_name != adam_protocol::stable_workflow_names::workflow_entry_workflow_id()
        || !engine.config().claims_deployment(&run.deployment_id)
    {
        return Err(SessionError::HookNotFound(id));
    }
    // The exact stored hook must still own its token. Delivery appends against its identity,
    // so an intervening disposal/end cannot retarget this command to a successor.
    let owner = engine
        .get_hook_by_token(&hook.token)
        .await
        .map_err(|error| map_hook_error(error, &id))?;
    if owner.hook_id != hook.hook_id || owner.run_id != session_id {
        return Err(SessionError::HookNotFound(id));
    }
    Ok(hook)
}

/// Resolves the session that currently owns a logical token without delivering anything.
pub async fn resolve_session_inbox(
    engine: &Engine,
    token: &str,
) -> SessionResult<SessionInboxAddress> {
    let physical = session_inbox_hook_token(token);
    let hook = engine
        .get_hook_by_token(&physical)
        .await
        .map_err(|error| map_hook_error(error, &physical))?;
    Ok(SessionInboxAddress {
        session_id: require_session_id(hook.metadata.as_ref())?,
    })
}

/// How long a reset waits for the retired owner to release its inbox
/// (`COMMAND_HOOK_READY_TIMEOUT_MS` in `execution/workflow-runtime.ts`).
pub const COMMAND_HOOK_READY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const HOOK_RELEASE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(20);

/// Waits until `owner_run_id` no longer owns the physical inbox hook `token`: the hook is gone
/// or another run has claimed it (`waitForHookRelease` in `execution/workflow-runtime.ts`). A
/// reset only reports success once its session has let go of the address, so the very next
/// message on that address starts a fresh session instead of reaching the retiring one.
pub async fn wait_for_hook_release(
    engine: &Engine,
    token: &str,
    owner_run_id: &str,
) -> SessionResult<()> {
    let deadline = tokio::time::Instant::now() + COMMAND_HOOK_READY_TIMEOUT;
    loop {
        match engine.get_hook_by_token(token).await {
            Ok(hook) if hook.run_id != owner_run_id => return Ok(()),
            Ok(_) => {}
            Err(error) => match map_hook_error(error, token) {
                SessionError::HookNotFound(_) => return Ok(()),
                other => return Err(other),
            },
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(SessionError::message(format!(
                "Timed out waiting for session \"{owner_run_id}\" to release inbox \"{token}\"."
            )));
        }
        tokio::time::sleep(HOOK_RELEASE_POLL_INTERVAL).await;
    }
}

/// Waits (bounded by [`COMMAND_HOOK_READY_TIMEOUT`], best effort) until `run_id` is terminal or
/// gone. Used after a reset released its inbox, so the retired session reads as inactive.
pub async fn wait_for_run_settled(engine: &std::sync::Arc<Engine>, run_id: &str) {
    let deadline = tokio::time::Instant::now() + COMMAND_HOOK_READY_TIMEOUT;
    loop {
        match engine.get_run(run_id).status().await {
            Ok(status) if !status.is_terminal() => {}
            _ => return,
        }
        if tokio::time::Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep(HOOK_RELEASE_POLL_INTERVAL).await;
    }
}

/// Reads the public session identity out of hook metadata.
pub fn require_session_id(metadata: Option<&JsonValue>) -> SessionResult<String> {
    metadata
        .and_then(|value| value.get(SESSION_INBOX_SESSION_ID_METADATA_KEY))
        .and_then(JsonValue::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .ok_or_else(|| SessionError::message("Session hook metadata is missing its session ID."))
}

fn map_hook_error(error: WorldError, token: &str) -> SessionError {
    match error {
        WorldError::HookNotFound(_) | WorldError::RunNotFound(_) | WorldError::RunExpired(_) => {
            SessionError::HookNotFound(token.to_string())
        }
        other => other.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn derives_logical_tokens_from_both_address_forms() {
        assert_eq!(
            SessionAddress::Token("slack:thread-1".into())
                .logical_token()
                .unwrap(),
            "slack:thread-1"
        );
        assert_eq!(
            SessionAddress::session("sess_1").logical_token().unwrap(),
            "eve:session:sess_1:inbox"
        );
        assert!(SessionAddress::session("bad:id").logical_token().is_err());
    }

    #[test]
    fn requires_a_session_id_in_hook_metadata() {
        assert_eq!(
            require_session_id(Some(&json!({ "sessionId": "sess_1" }))).unwrap(),
            "sess_1"
        );
        assert!(require_session_id(Some(&json!({ "sessionId": "" }))).is_err());
        assert!(require_session_id(None).is_err());
    }
}
