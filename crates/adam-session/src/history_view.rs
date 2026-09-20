//! The execution-owned history view (`execution/history-view.ts`).
//!
//! Raw durable history is projected before it crosses any message-bearing boundary, so memory
//! records persisted in session state are folded back into the model-visible messages.

use std::sync::Arc;

use adam_context::memory_state::project_memory_history_from_session_state;
use adam_harness::history_view::{HistoryViewPreparer, HistoryViewProjector, PreparedHistoryView};
use adam_harness::types::HarnessSession;
use adam_protocol::ModelMessage;

/// The history view one durable step works with.
pub struct ExecutionHistoryView {
    preparer: HistoryViewPreparer,
    projector: HistoryViewProjector,
    initial: PreparedHistoryView,
}

impl ExecutionHistoryView {
    /// Builds the view for the session entering a step.
    pub fn new(session: &HarnessSession) -> Self {
        // A projection failure means the persisted memory records are unreadable; the raw
        // history is the only safe view, and the memory tier reports the failure itself.
        let projector: HistoryViewProjector = Arc::new(|messages, state| {
            project_memory_history_from_session_state(messages, state)
                .unwrap_or_else(|_| messages.to_vec())
        });
        let mut preparer = HistoryViewPreparer::new(None, Some(projector.clone()));
        let initial = preparer
            .prepare(&session.history, session.state.as_ref())
            .clone();
        ExecutionHistoryView {
            preparer,
            projector,
            initial,
        }
    }

    /// The view prepared for the session that entered the step.
    pub fn initial(&self) -> &PreparedHistoryView {
        &self.initial
    }

    /// The projector handed to the harness so it re-projects at its own boundaries.
    pub fn projector(&self) -> HistoryViewProjector {
        self.projector.clone()
    }

    /// Prepares the view for one session snapshot.
    pub fn prepare(&mut self, session: &HarnessSession) -> PreparedHistoryView {
        self.preparer
            .prepare(&session.history, session.state.as_ref())
            .clone()
    }

    /// The projected messages for one session snapshot.
    pub fn messages(&mut self, session: &HarnessSession) -> Vec<ModelMessage> {
        self.prepare(session).messages
    }
}
