//! Error taxonomy, mirroring `@workflow/errors` where eve observes the class.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Serializable error carried in the event log (`StructuredError`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StructuredError {
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    /// `RunErrorCode` values (`USER_ERROR`, `RUNTIME_ERROR`, ...) or an application code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// The error's class name, when the thrower had one (`HookConflictError`, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Additional serializable properties of the thrown value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

impl StructuredError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            stack: None,
            code: None,
            name: None,
            data: None,
        }
    }
    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = Some(code.into());
        self
    }
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
}

impl std::fmt::Display for StructuredError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// Errors raised by a [`crate::WorldStore`].
#[derive(Debug, thiserror::Error)]
pub enum WorldError {
    #[error("Workflow run \"{0}\" not found")]
    RunNotFound(String),
    /// The run reached a terminal state and its retention has ended (or is zero).
    #[error("Workflow run \"{0}\" has expired")]
    RunExpired(String),
    #[error("Hook not found for token \"{0}\"")]
    HookNotFound(String),
    #[error("Step \"{step_id}\" not found in run \"{run_id}\"")]
    StepNotFound { run_id: String, step_id: String },
    /// A write that conflicts with the entity's current state (a second terminal event, an event
    /// for a terminal run, ...).
    #[error("{0}")]
    EntityConflict(String),
    #[error("Stream \"{name}\" of run \"{run_id}\" has expired")]
    StreamExpired { run_id: String, name: String },
    #[error("{0}")]
    InvalidRequest(String),
    /// No candidate run was created because another run owns its requested start address.
    #[error("Start address is already owned by run \"{conflicting_run_id}\"")]
    StartHookConflict { conflicting_run_id: String },
    /// The captured lease acquisition or step attempt no longer owns this mutation.
    #[error("The native execution owner is no longer current")]
    ExecutionOwnershipLost,
    /// Unknown custom stores must refuse guarded execution instead of approximating it.
    #[error("The workflow store does not support atomic execution fencing")]
    ExecutionFencingUnsupported,
    /// A physical publication write failed and its transaction was confirmed rolled back.
    /// This says nothing about caller admission; an uncertain commit must remain Storage.
    #[error("storage error: {0}")]
    PublicationWriteNotCommitted(String),
    #[error("storage error: {0}")]
    Storage(String),
}

impl WorldError {
    /// True for the errors eve treats as "the target is no longer active" when dispatching a
    /// session command (`isInactiveCommandTarget`).
    pub fn is_inactive_target(&self) -> bool {
        matches!(
            self,
            WorldError::HookNotFound(_)
                | WorldError::RunNotFound(_)
                | WorldError::RunExpired(_)
                | WorldError::EntityConflict(_)
        )
    }
}

/// Errors a step body returns. Anything not fatal is retried up to the step's `max_retries`.
#[derive(Debug, thiserror::Error)]
pub enum StepError {
    /// The owning native acquisition or attempt ended; never a new failed step outcome.
    #[error("Execution ownership was lost")]
    OwnershipLost,
    /// Never retried; bubbles into the workflow as a failed step.
    #[error("{0}")]
    Fatal(String),
    /// A native failure whose stable classification must survive the step/run boundary.
    #[error("{0}")]
    FatalStructured(Box<StructuredError>),
    /// Retried after `retry_after` (or the default backoff).
    #[error("{message}")]
    Retryable {
        message: String,
        retry_after: Option<DateTime<Utc>>,
    },
    /// An ordinary failure: retried with the default backoff.
    #[error("{0}")]
    Failed(String),
}

impl StepError {
    pub fn fatal(message: impl Into<String>) -> Self {
        StepError::Fatal(message.into())
    }
    pub fn failed(message: impl Into<String>) -> Self {
        StepError::Failed(message.into())
    }
    pub fn retryable(message: impl Into<String>, retry_after: Option<DateTime<Utc>>) -> Self {
        StepError::Retryable {
            message: message.into(),
            retry_after,
        }
    }
    pub fn message(&self) -> &str {
        match self {
            StepError::OwnershipLost => "Execution ownership was lost",
            StepError::Fatal(m) | StepError::Failed(m) => m,
            StepError::FatalStructured(error) => &error.message,
            StepError::Retryable { message, .. } => message,
        }
    }
    pub fn is_fatal(&self) -> bool {
        matches!(self, StepError::Fatal(_) | StepError::FatalStructured(_))
    }
}

impl From<Box<dyn std::error::Error + Send + Sync>> for StepError {
    fn from(error: Box<dyn std::error::Error + Send + Sync>) -> Self {
        if is_execution_ownership_lost(error.as_ref()) {
            StepError::OwnershipLost
        } else {
            StepError::Failed(error.to_string())
        }
    }
}

/// Detects only native ownership loss, including native writer wrappers on the source chain.
pub fn is_execution_ownership_lost(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut error = Some(error);
    let mut seen = std::collections::HashSet::new();
    while let Some(current) = error {
        if !seen.insert(current as *const dyn std::error::Error) {
            return false;
        }
        if matches!(
            current.downcast_ref::<WorldError>(),
            Some(WorldError::ExecutionOwnershipLost)
        ) || matches!(
            current.downcast_ref::<StepError>(),
            Some(StepError::OwnershipLost)
        ) || matches!(
            current.downcast_ref::<WorkflowError>(),
            Some(WorkflowError::World(WorldError::ExecutionOwnershipLost))
        ) {
            return true;
        }
        error = current.source();
    }
    false
}

impl From<WorldError> for StepError {
    fn from(error: WorldError) -> Self {
        if matches!(error, WorldError::ExecutionOwnershipLost) {
            StepError::OwnershipLost
        } else {
            StepError::Failed(error.to_string())
        }
    }
}

impl From<String> for StepError {
    fn from(message: String) -> Self {
        StepError::Failed(message)
    }
}

/// Errors observed inside a workflow body or when awaiting a run.
#[derive(Debug, thiserror::Error)]
pub enum WorkflowError {
    /// A step exhausted its retries or failed fatally. The message follows eve's
    /// `Step "<name>" failed after N retries: <message>` when retries were exhausted.
    #[error("{error}")]
    StepFailed {
        step_id: String,
        error: StructuredError,
    },
    /// The body asked for a hook token that another active run owns.
    #[error("Hook token \"{token}\" is already in use (run \"{conflicting_run_id}\")")]
    HookConflict {
        token: String,
        conflicting_run_id: String,
    },
    /// The event log does not match what the body did on this replay.
    #[error("Replay divergence: {0}")]
    ReplayDivergence(String),
    /// The run was cancelled while the body was executing.
    #[error("Workflow run \"{0}\" was cancelled")]
    Cancelled(String),
    /// The workflow body returned an application error.
    #[error("{0}")]
    Failed(StructuredError),
    /// A run awaited through a handle failed.
    #[error("Workflow run \"{run_id}\" failed: {error}")]
    RunFailed {
        run_id: String,
        error: StructuredError,
    },
    #[error(transparent)]
    World(#[from] WorldError),
    #[error("Workflow \"{0}\" is not registered")]
    NotRegistered(String),
}

impl WorkflowError {
    pub fn failed(message: impl Into<String>) -> Self {
        WorkflowError::Failed(StructuredError::new(message))
    }

    /// Whether this is a once-only step that a resume found cut off: it may or may not have
    /// happened, and it was not run again ([`crate::ctx::StepEffect::OnceOnly`]).
    pub fn is_interrupted(&self) -> bool {
        matches!(
            self,
            WorkflowError::StepFailed { error, .. }
                if error.code.as_deref() == Some(crate::ctx::STEP_INTERRUPTED)
        )
    }

    /// The structured form persisted in `run_failed`.
    pub fn to_structured(&self) -> StructuredError {
        match self {
            WorkflowError::StepFailed { error, .. } => error.clone(),
            WorkflowError::Failed(error) | WorkflowError::RunFailed { error, .. } => error.clone(),
            WorkflowError::HookConflict { .. } => {
                StructuredError::new(self.to_string()).with_name("HookConflictError")
            }
            WorkflowError::ReplayDivergence(_) => {
                StructuredError::new(self.to_string()).with_code("REPLAY_DIVERGENCE")
            }
            WorkflowError::Cancelled(_) => {
                StructuredError::new(self.to_string()).with_name("WorkflowRunCancelledError")
            }
            WorkflowError::World(error) => {
                StructuredError::new(error.to_string()).with_code("RUNTIME_ERROR")
            }
            WorkflowError::NotRegistered(_) => {
                StructuredError::new(self.to_string()).with_code("WORKFLOW_NOT_REGISTERED")
            }
        }
    }

    pub fn is_hook_conflict(&self) -> bool {
        matches!(self, WorkflowError::HookConflict { .. })
    }
}

impl From<StructuredError> for WorkflowError {
    fn from(error: StructuredError) -> Self {
        WorkflowError::Failed(error)
    }
}

#[cfg(test)]
mod ownership_tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("native wrapper")]
    struct Wrapped(#[source] WorldError);

    #[test]
    fn ownership_loss_survives_native_source_wrapping_without_trusting_text() {
        let native: Box<dyn std::error::Error + Send + Sync> =
            Box::new(Wrapped(WorldError::ExecutionOwnershipLost));
        assert!(is_execution_ownership_lost(native.as_ref()));
        assert!(matches!(StepError::from(native), StepError::OwnershipLost));
        let text = WorldError::Storage(WorldError::ExecutionOwnershipLost.to_string());
        assert!(!is_execution_ownership_lost(&text));
        assert!(matches!(StepError::from(text), StepError::Failed(_)));
        assert!(!is_execution_ownership_lost(
            &WorldError::ExecutionFencingUnsupported
        ));
        let transparent: Box<dyn std::error::Error + Send + Sync> =
            Box::new(WorkflowError::World(WorldError::ExecutionOwnershipLost));
        assert!(is_execution_ownership_lost(transparent.as_ref()));
        assert!(matches!(
            StepError::from(transparent),
            StepError::OwnershipLost
        ));
    }
}
