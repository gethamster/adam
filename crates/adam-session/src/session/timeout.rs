//! Session deadlines (`execution/session/timeout.ts`).

use chrono::{DateTime, Utc};

/// Default time a session may remain idle after its latest settled turn.
pub const DEFAULT_SESSION_TIMEOUT_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

/// The absolute deadline for a timeout, or `None` when the session never expires.
pub fn session_timeout_deadline(
    timeout_ms: Option<i64>,
    started_at: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    Some(started_at + chrono::Duration::milliseconds(timeout_ms?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_disabled_timeout_has_no_deadline() {
        let now = Utc::now();
        assert_eq!(session_timeout_deadline(None, now), None);
        assert_eq!(
            session_timeout_deadline(Some(1_000), now),
            Some(now + chrono::Duration::milliseconds(1_000))
        );
    }

    #[test]
    fn the_default_lifetime_is_thirty_days() {
        assert_eq!(DEFAULT_SESSION_TIMEOUT_MS, 2_592_000_000);
    }
}
