//! Session stream event ids (`protocol/event-id.ts`).

use crate::ulid::{create_ulid, is_ulid};

/// Prefix stamped on every eve session stream event id.
pub const EVENT_ID_PREFIX: &str = "evt_";

/// Mints the id carried on one session stream event's `meta.id`: `evt_` followed by a ULID.
pub fn create_event_id() -> String {
    format!("{EVENT_ID_PREFIX}{}", create_ulid())
}

/// Returns true when `value` has the shape [`create_event_id`] produces. Shape-only.
pub fn is_event_id(value: &str) -> bool {
    value.strip_prefix(EVENT_ID_PREFIX).is_some_and(is_ulid)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_a_ulid() {
        let id = create_event_id();
        assert!(id.starts_with(EVENT_ID_PREFIX));
        assert!(is_ulid(&id[EVENT_ID_PREFIX.len()..]));
        assert!(is_event_id(&id));
    }

    #[test]
    fn rejects_a_bare_ulid_a_wrong_length_or_a_non_crockford_character() {
        let body = create_event_id()[EVENT_ID_PREFIX.len()..].to_string();
        assert!(!is_event_id(&body));
        assert!(!is_event_id(&format!("{EVENT_ID_PREFIX}{}", &body[1..])));
        assert!(!is_event_id(&format!("{EVENT_ID_PREFIX}U{}", &body[1..])));
    }
}
