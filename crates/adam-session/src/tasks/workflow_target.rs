//! Whether a workflow hook or run can still accept task traffic
//! (`execution/tasks/workflow-target.ts`).

use adam_workflow::WorldError;

/// Whether a workflow hook or run can no longer accept task traffic.
///
/// eve walks the cause chain for `HookNotFoundError`, `WorkflowRunNotFoundError`,
/// `RunExpiredError` and `EntityConflictError`; adam's store raises exactly those four as
/// [`WorldError`] variants, which [`WorldError::is_inactive_target`] already classifies.
pub fn is_task_workflow_target_gone(error: &WorldError) -> bool {
    error.is_inactive_target()
}

/// The same verdict for an error that already crossed a durable step boundary and survives only
/// as its message (adam journals step failures as strings, so the typed variant is gone).
pub fn is_task_workflow_target_gone_message(message: &str) -> bool {
    message.contains("Hook not found for token")
        || message.contains("not found")
        || message.contains("has expired")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_four_inactive_target_errors_are_gone() {
        assert!(is_task_workflow_target_gone(&WorldError::HookNotFound(
            "t".into()
        )));
        assert!(is_task_workflow_target_gone(&WorldError::RunNotFound(
            "r".into()
        )));
        assert!(is_task_workflow_target_gone(&WorldError::RunExpired(
            "r".into()
        )));
        assert!(is_task_workflow_target_gone(&WorldError::EntityConflict(
            "c".into()
        )));
    }

    #[test]
    fn other_store_errors_are_not_gone() {
        assert!(!is_task_workflow_target_gone(&WorldError::Storage(
            "disk".into()
        )));
        assert!(!is_task_workflow_target_gone(&WorldError::InvalidRequest(
            "bad".into()
        )));
    }

    #[test]
    fn a_journaled_hook_not_found_message_is_gone() {
        assert!(is_task_workflow_target_gone_message(
            "Hook not found for token \"tok\""
        ));
        assert!(!is_task_workflow_target_gone_message("disk is on fire"));
    }
}
