//! The execution-owned history view (`execution/history-view.ts`).
//!
//! Raw durable history is projected before it crosses any message-bearing boundary, so memory
//! records persisted in session state are folded back into the model-visible messages.

use std::sync::Arc;

use adam_context::memory_state::project_memory_history_from_session_state;
use adam_harness::history_view::{HistoryViewPreparer, HistoryViewProjector, PreparedHistoryView};
use adam_harness::types::HarnessSession;
use adam_protocol::{JsonObject, ModelMessage};

use crate::error::{SessionError, SessionResult};

/// A fallible projection stage over raw history: the stage eve's `projectMemoryHistoryFromSessionState`
/// runs first (`identityHistoryViewProjector`), which `turn-step.test.ts` mocks to hide messages
/// or to fail.
pub type HistoryIdentityStage = Arc<
    dyn Fn(
            &[ModelMessage],
            Option<&JsonObject>,
        ) -> Result<Vec<ModelMessage>, adam_channel::BoxError>
        + Send
        + Sync,
>;

/// The history view one durable step works with.
pub struct ExecutionHistoryView {
    preparer: HistoryViewPreparer,
    projector: HistoryViewProjector,
    initial: PreparedHistoryView,
}

fn project(
    identity: Option<&HistoryIdentityStage>,
    messages: &[ModelMessage],
    state: Option<&JsonObject>,
) -> SessionResult<Vec<ModelMessage>> {
    let messages = match identity {
        None => messages.to_vec(),
        Some(stage) => stage(messages, state).map_err(SessionError::from_box)?,
    };
    project_memory_history_from_session_state(&messages, state)
        .map_err(|error| SessionError::message(error.to_string()))
}

impl ExecutionHistoryView {
    /// Builds the view for the session entering a step. The initial projection runs eagerly and
    /// its failure fails the step, as eve's `createExecutionHistoryView` does, before any
    /// authored delivery or runtime callback sees the history.
    pub fn new(session: &HarnessSession) -> SessionResult<Self> {
        Self::with_identity_stage(session, None)
    }

    /// [`ExecutionHistoryView::new`] with a replaced identity stage (a test seam).
    pub fn with_identity_stage(
        session: &HarnessSession,
        identity: Option<HistoryIdentityStage>,
    ) -> SessionResult<Self> {
        let initial = PreparedHistoryView {
            messages: project(identity.as_ref(), &session.history, session.state.as_ref())?,
            source_messages: session.history.to_vec(),
            source_state: session.state.clone(),
        };
        // Later boundaries re-project inside the harness, whose projector is infallible: there a
        // projection failure means the persisted memory records became unreadable mid-step, the
        // raw history is the only safe view, and the memory tier reports the failure itself.
        let projector: HistoryViewProjector = Arc::new(move |messages, state| {
            project(identity.as_ref(), messages, state).unwrap_or_else(|_| messages.to_vec())
        });
        let preparer = HistoryViewPreparer::new(Some(initial.clone()), Some(projector.clone()));
        Ok(ExecutionHistoryView {
            preparer,
            projector,
            initial,
        })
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
