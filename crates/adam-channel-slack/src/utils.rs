//! Inbound event dedupe bookkeeping (`public/channels/slack/utils.ts`).

use std::collections::VecDeque;

use parking_lot::Mutex;

const MAX_HANDLED_EVENTS: usize = 10_000;

/// Bounded insertion-ordered set of Slack `event_id`s already handled by this process.
///
/// eve keeps a `Set<string>` and relies on JavaScript's insertion-ordered iteration to evict the
/// oldest half once the set exceeds [`MAX_HANDLED_EVENTS`]; the `VecDeque` here reproduces that
/// order explicitly. Light-weight and per-process, exactly as eve documents: not reliable across
/// multiple invocations.
#[derive(Debug, Default)]
pub struct HandledEvents {
    inner: Mutex<HandledEventsInner>,
}

#[derive(Debug, Default)]
struct HandledEventsInner {
    order: VecDeque<String>,
    seen: std::collections::HashSet<String>,
}

impl HandledEvents {
    /// A new, empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// `handledEvents.has(eventId)`.
    pub fn contains(&self, event_id: &str) -> bool {
        self.inner.lock().seen.contains(event_id)
    }

    /// Number of retained event ids.
    pub fn len(&self) -> usize {
        self.inner.lock().order.len()
    }

    /// Whether nothing has been recorded yet.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// `markEventHandled(eventId, handledEvents)`: records the id, then evicts the oldest entries
/// down to half the cap once the set grows past [`MAX_HANDLED_EVENTS`].
pub fn mark_event_handled(event_id: &str, handled_events: &HandledEvents) {
    let mut guard = handled_events.inner.lock();
    if guard.seen.insert(event_id.to_string()) {
        guard.order.push_back(event_id.to_string());
    }
    if guard.order.len() > MAX_HANDLED_EVENTS {
        while guard.order.len() > MAX_HANDLED_EVENTS / 2 {
            if let Some(oldest) = guard.order.pop_front() {
                guard.seen.remove(&oldest);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mark_event_handled_evicts_half_when_over_the_cap() {
        let handled = HandledEvents::new();
        for index in 0..MAX_HANDLED_EVENTS {
            mark_event_handled(&format!("Ev{index}"), &handled);
        }
        assert_eq!(handled.len(), MAX_HANDLED_EVENTS);
        assert!(handled.contains("Ev0"));

        mark_event_handled("Ev-overflow", &handled);

        assert_eq!(handled.len(), MAX_HANDLED_EVENTS / 2);
        assert!(!handled.contains("Ev0"));
        assert!(handled.contains("Ev-overflow"));
    }

    #[test]
    fn marking_the_same_event_twice_keeps_one_entry() {
        let handled = HandledEvents::new();
        mark_event_handled("Ev1", &handled);
        mark_event_handled("Ev1", &handled);
        assert_eq!(handled.len(), 1);
        assert!(handled.contains("Ev1"));
    }
}
