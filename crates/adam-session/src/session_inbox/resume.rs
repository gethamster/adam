//! Resuming the current owner of a session address (`execution/session-inbox/resume.ts`).
//!
//! adam has no legacy-session driver and no deployment handoff, so the retry window eve needs
//! while an address is briefly unowned is gone: an address is either owned or the session is.

use adam_protocol::JsonValue;
use adam_workflow::{Engine, WorldError};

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
    let token = address.logical_token()?;
    let physical = session_inbox_hook_token(&token);
    let resumed = engine
        .resume_hook(&physical, command)
        .await
        .map_err(|error| map_hook_error(error, &physical))?;
    let session_id = match address.session_id() {
        Some(session_id) => session_id.to_string(),
        // eve's `AcceptedSessionIdentityError`: the command is already accepted at this point, so
        // the failure names that instead of looking like a rejected delivery.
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
    })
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

/// A keyed cold start acknowledges the winner of the continuation claim, even if its own
/// candidate loses. A caller may safely retry the same key when identity is not ready yet.
#[allow(
    clippy::disallowed_methods,
    reason = "ingress readiness polling runs outside durable workflow bodies"
)]
pub async fn wait_for_continuation_owner(
    engine: &Engine,
    token: &str,
) -> SessionResult<SessionInboxAddress> {
    let deadline = tokio::time::Instant::now() + COMMAND_HOOK_READY_TIMEOUT;
    loop {
        match resolve_session_inbox(engine, token).await {
            Ok(owner) => return Ok(owner),
            Err(error) if error.is_inactive_command_target() => {}
            Err(error) => return Err(error),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(SessionError::message(
                "Delivery accepted, but its session identity is not ready. Retry with the same idempotencyKey.",
            ));
        }
        tokio::time::sleep(HOOK_RELEASE_POLL_INTERVAL).await;
    }
}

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
