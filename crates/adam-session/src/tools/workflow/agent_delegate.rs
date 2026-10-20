//! The seam a workflow tool body reaches its owner's subagent tier through
//! (`execution/tools/subagent/invoke-agent.ts` as `body.ts` sees it).
//!
//! `ctx.agent(...)` and `ctx.ask(...)` inside a workflow tool need the owner-held material a body
//! never has (auth, capabilities, the agent handle store) and the reply hook that carries the
//! answer back. `adam-subagents` owns that protocol but sits *above* this crate, so it registers
//! its implementation here once at boot. With no delegate installed the body reports the same
//! "requires the subagent runtime" error it always has.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::tool::{AgentInput, ToolError, ToolInputRequest, ToolInputResponse};
use adam_protocol::{JsonValue, WorkflowToolRunRef};
use adam_workflow::WorkflowCtx;

/// One delegated call a workflow tool body makes on its owner.
pub struct WorkflowDelegateCall<'a> {
    pub ctx: &'a WorkflowCtx,
    /// The run's identity, stamped on every message it sends.
    pub from: &'a WorkflowToolRunRef,
    /// The owning session's inbox hook token.
    pub owner_inbox: &'a str,
    /// The run's own reply hook token.
    pub reply_to: &'a str,
    /// The body's abort signal (`ctx.abortSignal`): a cancelled task stops waiting on its
    /// child instead of holding the owner until the cleanup deadline.
    pub abort: &'a adam_definitions::context::CancelToken,
}

/// The owner-side implementation of `ctx.agent()` and `ctx.ask()` for workflow tool bodies.
pub trait WorkflowAgentDelegate: Send + Sync {
    /// `agent(target, input)`: spawn or continue a child agent and wait for its result.
    fn agent<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        target: &'a str,
        input: AgentInput,
    ) -> BoxFuture<'a, Result<JsonValue, ToolError>>;

    /// The invocation-bound options form; old delegates keep supporting ordinary calls and
    /// fail closed if an authored model override cannot be applied.
    fn agent_with_options<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        target: &'a str,
        input: AgentInput,
        options: adam_definitions::tool::AgentSessionOptions,
    ) -> BoxFuture<'a, Result<JsonValue, ToolError>> {
        if options.model.is_none() {
            return self.agent(call, target, input);
        }
        Box::pin(async {
            Err(ToolError::message(
                "This workflow delegate does not support session model overrides.",
            ))
        })
    }

    /// `ask(request)`: proxy one question to the human answering for the owning session.
    fn ask<'a>(
        &'a self,
        call: WorkflowDelegateCall<'a>,
        request: ToolInputRequest,
    ) -> BoxFuture<'a, Result<ToolInputResponse, ToolError>>;
}

static DELEGATE: std::sync::RwLock<Option<Arc<dyn WorkflowAgentDelegate>>> =
    std::sync::RwLock::new(None);

/// Registers the process-wide workflow agent delegate. Called once at boot by `adam-subagents`.
pub fn set_workflow_agent_delegate(delegate: Arc<dyn WorkflowAgentDelegate>) {
    *DELEGATE.write().unwrap_or_else(|error| error.into_inner()) = Some(delegate);
}

/// Clears the process-wide delegate (tests).
pub fn clear_workflow_agent_delegate() {
    *DELEGATE.write().unwrap_or_else(|error| error.into_inner()) = None;
}

/// The registered delegate, when one exists.
pub fn workflow_agent_delegate() -> Option<Arc<dyn WorkflowAgentDelegate>> {
    DELEGATE
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_delegate_is_installed_by_default() {
        clear_workflow_agent_delegate();
        assert!(workflow_agent_delegate().is_none());
    }
}
