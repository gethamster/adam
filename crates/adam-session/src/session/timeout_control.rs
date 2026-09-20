//! Workflow-body handle for one session deadline (`execution/session/timeout-control.ts`).

use adam_protocol::inbox::session_command_hook_token;
use adam_workflow::{WorkflowCtx, WorkflowError};
use chrono::{DateTime, Utc};

use crate::session::timeout_steps::{cancel_session_timeout, start_session_timeout};
use crate::session::timeout_workflow::SessionTimeoutWorkflowInput;

/// Arms and disposes the durable timer that targets one stable command inbox.
pub struct SessionTimeoutControl {
    ctx: WorkflowCtx,
    deadline: DateTime<Utc>,
    session_id: String,
    active: Option<String>,
}

impl SessionTimeoutControl {
    pub fn new(ctx: WorkflowCtx, deadline: DateTime<Utc>, session_id: impl Into<String>) -> Self {
        SessionTimeoutControl {
            ctx,
            deadline,
            session_id: session_id.into(),
            active: None,
        }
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
