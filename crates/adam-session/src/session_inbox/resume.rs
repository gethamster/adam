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
    Ok(ResumedSessionInboxHook {
        owner_run_id: resumed.run_id,
        session_id,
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
