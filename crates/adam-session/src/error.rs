//! Session-tier errors (`execution/workflow-errors.ts` plus the local failure classes).

use adam_definitions::BoxError;

/// One failure raised by the session tier.
#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    /// A hook token is already owned by another live run (`HookConflictError`).
    #[error("Hook token \"{token}\" is already in use (run \"{conflicting_run_id}\")")]
    HookConflict {
        token: String,
        conflicting_run_id: String,
    },
    /// The addressed session inbox does not exist (`HookNotFoundError`).
    #[error("no session inbox is registered for token \"{0}\"")]
    HookNotFound(String),
    /// The active turn was cancelled cooperatively (`TurnCancelledError`).
    #[error("the active turn was cancelled")]
    TurnCancelled,
    /// A durable checkpoint this deployment cannot read.
    #[error("Unsupported session checkpoint. Start a new session on this deployment.")]
    UnsupportedCheckpoint,
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Other(BoxError),
}

impl SessionError {
    pub fn message(message: impl Into<String>) -> Self {
        SessionError::Message(message.into())
    }
    /// Wraps a boxed error, keeping a turn cancellation anywhere in its cause chain (eve's
    /// `isTurnCancellation` walks `cause`) classified as [`SessionError::TurnCancelled`].
    pub fn from_box(error: BoxError) -> Self {
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error.as_ref());
        while let Some(cause) = current {
            if let Some(harness) = cause.downcast_ref::<adam_harness::HarnessError>()
                && adam_harness::turn_cancellation::is_turn_cancellation(harness)
            {
                return SessionError::TurnCancelled;
            }
            if let Some(session) = cause.downcast_ref::<SessionError>()
                && session.is_turn_cancellation()
            {
                return SessionError::TurnCancelled;
            }
            current = cause.source();
        }
        SessionError::Other(error)
    }
    /// Whether a command target is inactive: the addressed session is gone rather than failing
    /// (`isInactiveCommandTarget`).
    pub fn is_inactive_command_target(&self) -> bool {
        matches!(self, SessionError::HookNotFound(_))
    }
    pub fn is_hook_conflict(&self) -> bool {
        matches!(self, SessionError::HookConflict { .. })
    }
    pub fn is_turn_cancellation(&self) -> bool {
        matches!(self, SessionError::TurnCancelled)
    }
}

impl From<serde_json::Error> for SessionError {
    fn from(error: serde_json::Error) -> Self {
        SessionError::Other(Box::new(error))
    }
}

impl From<adam_harness::HarnessError> for SessionError {
    fn from(error: adam_harness::HarnessError) -> Self {
        if adam_harness::turn_cancellation::is_turn_cancellation(&error) {
            return SessionError::TurnCancelled;
        }
        SessionError::Other(Box::new(error))
    }
}

impl From<adam_context::ContextError> for SessionError {
    fn from(error: adam_context::ContextError) -> Self {
        SessionError::Other(Box::new(error))
    }
}

impl From<adam_workflow::WorldError> for SessionError {
    fn from(error: adam_workflow::WorldError) -> Self {
        SessionError::Other(Box::new(error))
    }
}

impl From<adam_workflow::WorkflowError> for SessionError {
    fn from(error: adam_workflow::WorkflowError) -> Self {
        match error {
            adam_workflow::WorkflowError::HookConflict {
                token,
                conflicting_run_id,
            } => SessionError::HookConflict {
                token,
                conflicting_run_id,
            },
            other => SessionError::Other(Box::new(other)),
        }
    }
}

impl From<String> for SessionError {
    fn from(message: String) -> Self {
        SessionError::Message(message)
    }
}

impl From<&str> for SessionError {
    fn from(message: &str) -> Self {
        SessionError::Message(message.to_string())
    }
}

pub type SessionResult<T> = Result<T, SessionError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn boxed_harness_turn_cancellations_stay_turn_cancellations() {
        let declined: BoxError = Box::new(adam_harness::HarnessError::session_limit_declined());
        assert!(SessionError::from_box(declined).is_turn_cancellation());
        let cancelled: BoxError = Box::new(adam_harness::HarnessError::turn_cancelled());
        assert!(SessionError::from_box(cancelled).is_turn_cancellation());
        let failed: BoxError = Box::new(adam_harness::HarnessError::message("boom"));
        assert!(!SessionError::from_box(failed).is_turn_cancellation());
    }
}
