//! Workflow-body handle for one session deadline (`execution/session/timeout-control.ts`).

use adam_protocol::inbox::session_command_hook_token;
use adam_workflow::{WorkflowCtx, WorkflowError};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::session::timeout_steps::{cancel_session_timeout, start_session_timeout};
use crate::session::timeout_workflow::SessionTimeoutWorkflowInput;

/// Arms and disposes the durable timer that targets one stable command inbox.
pub struct SessionTimeoutControl {
    ctx: WorkflowCtx,
    deadline: DateTime<Utc>,
    session_id: String,
    active: Option<String>,
    idle_window: Option<chrono::Duration>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TimeoutCheckpoint {
    deadline: DateTime<Utc>,
    session_id: String,
    active: Option<String>,
    idle_window_ms: Option<i64>,
}

impl SessionTimeoutControl {
    pub(crate) fn checkpoint(&self) -> TimeoutCheckpoint {
        TimeoutCheckpoint {
            deadline: self.deadline,
            session_id: self.session_id.clone(),
            active: self.active.clone(),
            idle_window_ms: self.idle_window.map(|value| value.num_milliseconds()),
        }
    }

    pub(crate) fn from_checkpoint(
        ctx: WorkflowCtx,
        value: TimeoutCheckpoint,
    ) -> Result<Self, WorkflowError> {
        if value.session_id != ctx.run_id() {
            return Err(WorkflowError::failed(
                "The saved Session deadline belongs to another conversation.",
            ));
        }
        Ok(Self {
            ctx,
            deadline: value.deadline,
            session_id: value.session_id,
            active: value.active,
            idle_window: value.idle_window_ms.map(chrono::Duration::milliseconds),
        })
    }

    pub fn new(ctx: WorkflowCtx, deadline: DateTime<Utc>, session_id: impl Into<String>) -> Self {
        SessionTimeoutControl {
            ctx,
            deadline,
            session_id: session_id.into(),
            active: None,
            idle_window: None,
        }
    }

    /// An idle timer initially preserves the persisted creation deadline, then extends from
    /// settled turns using the workflow's replay-stable clock (Eve #5119).
    pub fn idle(ctx: WorkflowCtx, deadline: DateTime<Utc>, session_id: impl Into<String>) -> Self {
        let idle_window = deadline - ctx.metadata().started_at;
        Self {
            idle_window: Some(idle_window),
            ..Self::new(ctx, deadline, session_id)
        }
    }

    /// Records activity without a durable write or creating another timer.
    pub fn record_activity(&mut self) {
        if let Some(window) = self.idle_window {
            self.deadline = self.ctx.now() + window;
        }
    }

    /// Returns true when the entire idle window elapsed. An early timer is replaced only now,
    /// after the previous timer has fired, rather than on every turn.
    pub async fn handle_timer_elapsed(&mut self) -> Result<bool, WorkflowError> {
        self.active = None;
        if self.ctx.now() >= self.deadline {
            return Ok(true);
        }
        self.start().await?;
        Ok(false)
    }

    /// Arms the timer once.
    pub async fn start(&mut self) -> Result<(), WorkflowError> {
        if self.active.is_some() {
            return Ok(());
        }
        let run_id = start_session_timeout(
            &self.ctx,
            &SessionTimeoutWorkflowInput {
                deadline: self.deadline,
                owner_run_id: self.ctx.run_id(),
                token: session_command_hook_token(&self.session_id),
            },
        )
        .await?;
        self.active = Some(run_id);
        Ok(())
    }

    /// Cancels the armed timer, if any.
    pub async fn dispose(&mut self) -> Result<(), WorkflowError> {
        let Some(run_id) = self.active.take() else {
            return Ok(());
        };
        cancel_session_timeout(&self.ctx, &run_id).await
    }
}
