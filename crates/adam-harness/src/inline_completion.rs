//! Native, session-owned admission and acknowledgement for selected inline tool operations.

use std::sync::Arc;

use adam_context::{ContextReaderExt, current_context};
use adam_definitions::BoxFuture;
use adam_definitions::tool::ToolCompletionLease;

use crate::error::{HarnessError, HarnessResult};

/// The advertised call selected by the harness; the journal seals its actual session binding.
#[derive(Clone, Debug)]
pub struct InlineCompletionCall {
    pub tool_name: String,
    pub tool_call_id: String,
}

/// Private durable admission owned by the active session workflow.
pub trait InlineCompletionJournal: Send + Sync {
    /// Persists the beginning of one native operation before its executor can run.
    fn begin(
        &self,
        call: InlineCompletionCall,
    ) -> BoxFuture<'_, HarnessResult<Arc<dyn ToolCompletionLease>>>;
    /// Rejects model admission while any operation lacks a positive completion acknowledgement.
    fn check_admission(&self) -> BoxFuture<'_, HarnessResult<()>>;
}

adam_context::context_key!(transient pub static INLINE_COMPLETION_JOURNAL_KEY: Arc<dyn InlineCompletionJournal> = "eve.internal.inlineCompletionJournal");

/// The session-bound journal installed by the workflow before native callbacks run.
pub fn current_journal() -> Option<Arc<dyn InlineCompletionJournal>> {
    current_context()?
        .lock()
        .get(&INLINE_COMPLETION_JOURNAL_KEY)
        .cloned()
}

pub(crate) fn unavailable() -> HarnessError {
    HarnessError::boundary_hook(HarnessError::message(
        "The inline tool completion journal is unavailable.",
    ))
}
