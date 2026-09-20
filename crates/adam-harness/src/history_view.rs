//! Prepared history views (`shared/history-view.ts`).

use std::sync::Arc;

use adam_protocol::ModelMessage;

use crate::types::SessionStateMap;

/// Projects raw durable history for one message-bearing boundary.
pub type HistoryViewProjector =
    Arc<dyn Fn(&[ModelMessage], Option<&SessionStateMap>) -> Vec<ModelMessage> + Send + Sync>;

/// A projected view alongside the source it was computed from.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedHistoryView {
    pub messages: Vec<ModelMessage>,
    pub source_messages: Vec<ModelMessage>,
    pub source_state: Option<SessionStateMap>,
}

pub fn identity_history_view_projector() -> HistoryViewProjector {
    Arc::new(|messages, _state| messages.to_vec())
}

/// Prepares a view, reusing `previous` when the source is unchanged.
pub fn prepare_history_view(
    messages: &[ModelMessage],
    previous: Option<&PreparedHistoryView>,
    projector: Option<&HistoryViewProjector>,
    state: Option<&SessionStateMap>,
) -> PreparedHistoryView {
    if let Some(previous) = previous
        && previous.source_messages == messages
        && previous.source_state.as_ref() == state
    {
        return previous.clone();
    }
    let projected = match projector {
        Some(projector) => projector(messages, state),
        None => messages.to_vec(),
    };
    PreparedHistoryView {
        messages: projected,
        source_messages: messages.to_vec(),
        source_state: state.cloned(),
    }
}

/// A stateful preparer that remembers the last view (`createHistoryViewPreparer`).
pub struct HistoryViewPreparer {
    previous: Option<PreparedHistoryView>,
    projector: Option<HistoryViewProjector>,
}

impl HistoryViewPreparer {
    pub fn new(
        previous: Option<PreparedHistoryView>,
        projector: Option<HistoryViewProjector>,
    ) -> Self {
        Self {
            previous,
            projector,
        }
    }
    pub fn prepare(
        &mut self,
        messages: &[ModelMessage],
        state: Option<&SessionStateMap>,
    ) -> &PreparedHistoryView {
        let view = prepare_history_view(
            messages,
            self.previous.as_ref(),
            self.projector.as_ref(),
            state,
        );
        self.previous = Some(view);
        self.previous.as_ref().expect("just set")
    }
    /// The projected messages for `messages`.
    pub fn project(
        &mut self,
        messages: &[ModelMessage],
        state: Option<&SessionStateMap>,
    ) -> Vec<ModelMessage> {
        self.prepare(messages, state).messages.clone()
    }
}
