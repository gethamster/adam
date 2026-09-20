//! Session inbox addressing (`execution/session-inbox/address.ts`).

use serde::{Deserialize, Serialize};

/// Serialized-context key advertising a session's stable inbox.
pub const SESSION_INBOX_CONTEXT_KEY: &str = "eve.sessionInbox";
/// Hook metadata key that keeps public identity separate from hook ownership.
pub const SESSION_INBOX_SESSION_ID_METADATA_KEY: &str = "sessionId";

/// Stable inbox coordinates. The owner and deployment are intentionally absent.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionInboxAddress {
    pub session_id: String,
}

pub fn is_session_inbox_address(value: &serde_json::Value) -> bool {
    value
        .get("sessionId")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|id| !id.is_empty() && !id.contains(':'))
}

/// Returns whether a token belongs to eve's framework-reserved session namespace.
pub fn is_reserved_session_command_token(token: &str) -> bool {
    token.starts_with("eve:session:") || token.starts_with("eve:inbox:")
}

/// Logical stable command inbox token for a session.
pub fn session_command_hook_token(session_id: &str) -> String {
    format!("eve:session:{session_id}:inbox")
}

/// Physical hook token for a logical session address.
pub fn session_inbox_hook_token(token: &str) -> String {
    format!("eve:inbox:v1:{token}")
}

/// Marker a releasing owner leaves so ingress can tell "handoff in progress" from "no session".
pub fn session_handoff_marker_token(token: &str) -> String {
    format!("eve:inbox:handoff:{token}")
}
