//! Event id based deduplication (`protocol/event-dedupe.ts`).

use std::collections::HashSet;

use crate::message::StreamEvent;

/// Remembers which session-stream events have already been consumed, keyed on `meta.id`.
///
/// The window is unbounded because a bounded one cannot survive a rewind past its capacity.
#[derive(Debug, Default)]
pub struct EventDeduper {
    seen: HashSet<String>,
}

impl EventDeduper {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records `event` and returns true when it is new. Events without an id (persisted before
    /// stream version 20) are always admitted: there is nothing to deduplicate on.
    pub fn admit(&mut self, event: &StreamEvent) -> bool {
        match event.id() {
            None => true,
            Some(id) => self.seen.insert(id.to_string()),
        }
    }

    /// Number of ids currently remembered.
    pub fn size(&self) -> usize {
        self.seen.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{
        EventMeta, SessionStartedData, StreamEventBody, stamp_message_stream_event,
        stamp_test_event,
    };

    fn session_started(index: usize) -> StreamEvent {
        stamp_test_event(
            StreamEventBody::SessionStarted(SessionStartedData::default()),
            index,
        )
    }

    #[test]
    fn keys_on_the_event_id_rather_than_the_payload() {
        let mut deduper = EventDeduper::new();
        let replayed = session_started(0);
        assert!(deduper.admit(&replayed));
        assert!(!deduper.admit(&replayed));
        assert!(deduper.admit(&stamp_message_stream_event(
            StreamEventBody::SessionStarted(SessionStartedData::default()),
            None
        )));
        assert!(deduper.admit(&stamp_message_stream_event(
            StreamEventBody::SessionStarted(SessionStartedData::default()),
            None
        )));
        assert_eq!(deduper.size(), 3);
    }

    #[test]
    fn drops_the_whole_replay_when_a_long_session_rewinds_to_the_start() {
        let stream: Vec<_> = (0..25_000).map(session_started).collect();
        let mut deduper = EventDeduper::new();
        let first: Vec<_> = stream.iter().filter(|e| deduper.admit(e)).collect();
        let rewound: Vec<_> = stream.iter().filter(|e| deduper.admit(e)).collect();
        assert_eq!(first.len(), stream.len());
        assert!(rewound.is_empty());
    }

    #[test]
    fn admits_events_written_before_ids_existed_or_without_an_envelope() {
        let mut deduper = EventDeduper::new();
        let pre_v20 = StreamEvent {
            body: StreamEventBody::SessionStarted(SessionStartedData::default()),
            meta: Some(EventMeta {
                at: "2026-07-27T18:04:11.912Z".into(),
                id: None,
                delivery_ids: None,
            }),
        };
        assert!(deduper.admit(&pre_v20));
        assert!(deduper.admit(&pre_v20));
        let bare = StreamEvent {
            body: StreamEventBody::SessionStarted(SessionStartedData::default()),
            meta: None,
        };
        assert!(deduper.admit(&bare));
        assert_eq!(deduper.size(), 0);
    }
}
