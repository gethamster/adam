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
    /// An interrupted native effect has no verified result or complete usage evidence.
    #[error(
        "The interrupted request has no confirmed result or usage. Ask an administrator to check the interrupted request."
    )]
    EffectOutcomeUnknown,
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Other(BoxError),
}

impl SessionError {
    pub fn message(message: impl Into<String>) -> Self {
        SessionError::Message(message.into())
    }

    pub(crate) fn is_effect_outcome_unknown(&self) -> bool {
        match self {
            Self::EffectOutcomeUnknown => true,
            Self::Other(error) => error
                .downcast_ref::<adam_workflow::WorkflowError>()
                .is_some_and(|error| {
                    error.to_structured().code.as_deref() == Some("SESSION_EFFECT_OUTCOME_UNKNOWN")
                }),
            _ => false,
        }
    }

    /// Preserve native classifications across the Session entry boundary. Message text cannot
    /// mint a native error code or confer permission to retry an interrupted effect.
    pub(crate) fn into_workflow_error(self) -> adam_workflow::WorkflowError {
        match self {
            Self::Other(error) => match error.downcast::<adam_workflow::WorkflowError>() {
                Ok(error) => *error,
                Err(error) => adam_workflow::WorkflowError::failed(error.to_string()),
            },
            error => adam_workflow::WorkflowError::failed(error.to_string()),
        }
    }

    /// Transparent error wrappers can forward past the boxed native error itself.
    pub(crate) fn is_execution_ownership_lost(&self) -> bool {
        match self {
            Self::Other(error) => {
                adam_workflow::is_execution_ownership_lost(error.as_ref())
                    || error
                        .downcast_ref::<Self>()
                        .is_some_and(Self::is_execution_ownership_lost)
            }
            _ => false,
        }
    }
    /// Keeps native boundaries and turn cancellations typed across Rust error wrappers.
    /// A trusted boundary takes precedence over a cancellation in its cause chain.
    pub fn from_box(error: BoxError) -> Self {
        if adam_workflow::is_execution_ownership_lost(error.as_ref())
            || error
                .downcast_ref::<Self>()
                .is_some_and(Self::is_execution_ownership_lost)
        {
            return SessionError::Other(error);
        }
        if let Some(writer) =
            adam_harness::session_stream_write_error::find_session_stream_write_error(
                error.as_ref(),
            )
        {
            return SessionError::Other(Box::new(adam_harness::HarnessError::SessionStreamWrite(
                writer,
            )));
        }
        if let Some(boundary) = adam_harness::error::find_boundary_hook(error.as_ref()) {
            return SessionError::Other(Box::new(adam_harness::HarnessError::boundary_hook(
                adam_harness::HarnessError::message(boundary.to_string()),
            )));
        }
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
    /// Whether a trusted native cleanup boundary must take precedence over cancellation.
    pub fn is_boundary_hook(&self) -> bool {
        matches!(self, SessionError::Other(error) if adam_harness::error::find_boundary_hook(error.as_ref()).is_some())
    }
}

impl From<serde_json::Error> for SessionError {
    fn from(error: serde_json::Error) -> Self {
        SessionError::Other(Box::new(error))
    }
}

impl From<adam_harness::HarnessError> for SessionError {
    fn from(error: adam_harness::HarnessError) -> Self {
        Self::from_box(Box::new(error))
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
    fn native_owner_loss_survives_session_and_writer_wrappers_without_trusting_text() {
        let error = SessionError::from(adam_workflow::WorldError::ExecutionOwnershipLost);
        assert!(error.is_execution_ownership_lost());
        assert!(SessionError::from_box(Box::new(error)).is_execution_ownership_lost());
        let writer = adam_harness::HarnessError::SessionStreamWrite(
            adam_harness::session_stream_write_error::SessionStreamWriteError::from_writer(
                Box::new(adam_workflow::WorldError::ExecutionOwnershipLost),
            ),
        );
        assert!(SessionError::from(writer).is_execution_ownership_lost());
        assert!(
            !SessionError::message("Execution ownership was lost").is_execution_ownership_lost()
        );
    }

    #[test]
    fn boxed_harness_turn_cancellations_stay_turn_cancellations() {
        let declined: BoxError = Box::new(adam_harness::HarnessError::session_limit_declined());
        assert!(SessionError::from_box(declined).is_turn_cancellation());
        let cancelled: BoxError = Box::new(adam_harness::HarnessError::turn_cancelled());
        assert!(SessionError::from_box(cancelled).is_turn_cancellation());
        let failed: BoxError = Box::new(adam_harness::HarnessError::message("boom"));
        assert!(!SessionError::from_box(failed).is_turn_cancellation());
    }
    #[test]
    fn native_cleanup_boundary_wins_over_a_cancellation_cause() {
        let error = SessionError::from(adam_harness::HarnessError::BoundaryHook {
            message: "Credential cleanup could not be confirmed.".into(),
            cause: Some(Box::new(adam_harness::HarnessError::turn_cancelled())),
        });
        assert!(error.is_boundary_hook());
        assert!(!error.is_turn_cancellation());
        assert_eq!(
            error.to_string(),
            "Credential cleanup could not be confirmed."
        );
        assert!(
            !SessionError::from(adam_harness::HarnessError::Shape(
                adam_harness::ErrorShape {
                    name: Some("BoundaryHookError".into()),
                    message: "ordinary error data".into(),
                    ..Default::default()
                }
            ))
            .is_boundary_hook()
        );
    }
}
