//! Session inbox addressing (`execution/session-inbox/address.ts`).
//!
//! The wire names live in `adam-protocol` so channels can address a session without depending on
//! the execution tier; this module re-exports them under their eve file name.

pub use adam_protocol::inbox::{
    SESSION_INBOX_CONTEXT_KEY, SESSION_INBOX_SESSION_ID_METADATA_KEY, SessionInboxAddress,
    is_reserved_session_command_token, is_session_inbox_address, session_command_hook_token,
    session_handoff_marker_token, session_inbox_hook_token,
};

/// A session may claim at most this many addresses.
pub const MAX_SESSION_ADDRESSES: usize = 256;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_the_physical_token_from_the_logical_one() {
        let logical = session_command_hook_token("sess_1");
        assert_eq!(logical, "eve:session:sess_1:inbox");
        assert_eq!(
            session_inbox_hook_token(&logical),
            "eve:inbox:v1:eve:session:sess_1:inbox"
        );
        assert!(is_reserved_session_command_token(&logical));
        assert!(!is_reserved_session_command_token("slack:thread-1"));
    }
}
