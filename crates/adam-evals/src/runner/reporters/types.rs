//! The reporter lifecycle interface (`evals/runner/reporters/types.ts`).

use adam_protocol::message::RuntimeTraceContext;
use async_trait::async_trait;

use crate::types::{Eval, EvalResult, EvalRunSummary, EvalTraceContext, Target};

/// Context delivered when one eval is scheduled for execution.
#[derive(Clone, Debug)]
pub struct EvalStartEvent {
    pub evaluation: Eval,
    pub started_at: String,
    pub target: Target,
}

/// Context delivered once the runner observes a session's first trace.
#[derive(Clone, Debug)]
pub struct EvalSessionStartEvent {
    pub evaluation: Eval,
    pub started_at: String,
    pub target: Target,
    pub primary: bool,
    pub session_id: String,
    pub trace_context: RuntimeTraceContext,
}

/// Additional run context delivered with a completed eval result.
#[derive(Clone, Debug)]
pub struct EvalCompleteContext {
    pub evaluation: Eval,
    pub target: Target,
    pub trace_contexts: Vec<EvalTraceContext>,
}

/// Reporter lifecycle interface. The runner calls these methods at defined points during an
/// eval run.
///
/// Run-level reporters (console, JUnit) observe every eval in the run. Eval-defined reporters
/// observe only the evals that reference them.
#[async_trait]
pub trait EvalReporter: Send + Sync {
    /// Called once before any eval executes, with the evals this reporter observes.
    async fn on_run_start(&self, evaluations: &[Eval], target: &Target) -> Result<(), String>;

    /// Called when an observed eval is scheduled.
    async fn on_eval_start(&self, _event: &EvalStartEvent) -> Result<(), String> {
        Ok(())
    }

    /// Called once per session when its first trace context is observed. Sessions without
    /// trace instrumentation do not trigger it.
    async fn on_session_start(&self, _event: &EvalSessionStartEvent) -> Result<(), String> {
        Ok(())
    }

    /// Called after each observed eval completes, with its checks, scores and verdict.
    async fn on_eval_complete(
        &self,
        result: &EvalResult,
        context: Option<&EvalCompleteContext>,
    ) -> Result<(), String>;

    /// Called once when the run finishes, with the aggregated summary of the evals this
    /// reporter observes.
    async fn on_run_complete(&self, summary: &EvalRunSummary) -> Result<(), String>;
}
