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

#[cfg(test)]
mod tests {
    //! Port of `shared/history-view.test.ts`.

    use super::*;
    use parking_lot::Mutex;
    use serde_json::json;

    fn messages() -> Vec<ModelMessage> {
        vec![
            ModelMessage::user_text("first"),
            ModelMessage::assistant_text("second"),
        ]
    }

    fn state(retained: bool) -> SessionStateMap {
        let mut state = SessionStateMap::new();
        state.insert("retained".into(), json!(retained));
        state
    }

    #[test]
    fn preserves_the_exact_history_array_with_the_identity_projector() {
        let messages = messages();
        let prepared = prepare_history_view(&messages, None, None, None);

        assert_eq!(prepared.messages, messages);
        assert_eq!(identity_history_view_projector()(&messages, None), messages);
    }

    /// eve compares the raw array and state by identity; adam's owned views compare by value, so
    /// "a new but equal state object" is the one eve step that has no Rust counterpart and is
    /// exercised as a changed state instead.
    #[test]
    fn reuses_a_prepared_view_until_its_raw_messages_or_session_state_changes() {
        let calls = Arc::new(Mutex::new(0u32));
        let counter = Arc::clone(&calls);
        let projector: HistoryViewProjector = Arc::new(move |source, _state| {
            *counter.lock() += 1;
            source
                .iter()
                .filter(|message| **message != ModelMessage::assistant_text("second"))
                .cloned()
                .collect()
        });
        let mut preparer = HistoryViewPreparer::new(None, Some(projector));
        let messages = messages();
        let retained = state(true);

        let first = preparer.prepare(&messages, Some(&retained)).clone();
        let reused = preparer.prepare(&messages, Some(&retained)).clone();
        assert_eq!(reused, first);
        assert_eq!(*calls.lock(), 1);

        let mut next_messages = messages.clone();
        next_messages.push(ModelMessage::user_text("third"));
        let next = preparer.prepare(&next_messages, Some(&retained)).clone();
        assert_ne!(next, first);
        assert_eq!(*calls.lock(), 2);

        preparer.prepare(&next_messages, Some(&state(false)));
        assert_eq!(*calls.lock(), 3);
    }

    #[test]
    fn propagates_projector_failures_without_producing_a_partial_view() {
        let projector: HistoryViewProjector =
            Arc::new(|_messages, _state| panic!("projection failed"));
        let messages = messages();

        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            prepare_history_view(&messages, None, Some(&projector), None)
        }));

        assert!(outcome.is_err(), "the projector failure must propagate");
    }
}
