//! Hook ownership claims (`execution/hook-ownership.ts`).
//!
//! adam's engine reports a token conflict through the hook handle's registration outcome; this
//! module keeps eve's vocabulary so callers read the same way.

use crate::error::SessionError;

/// Whether an error is a hook-token conflict.
pub fn is_hook_conflict_error(error: &SessionError) -> bool {
    error.is_hook_conflict()
}

/// Builds the conflict error for a token another live run owns.
pub fn hook_conflict_error(token: &str, conflicting_run_id: &str) -> SessionError {
    SessionError::HookConflict {
        token: token.to_string(),
        conflicting_run_id: conflicting_run_id.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_a_conflict_error() {
        let error = hook_conflict_error("eve:inbox:v1:t", "wrun_1");
        assert!(is_hook_conflict_error(&error));
        assert!(!is_hook_conflict_error(&SessionError::message("other")));
        assert!(error.to_string().contains("wrun_1"));
    }
}
