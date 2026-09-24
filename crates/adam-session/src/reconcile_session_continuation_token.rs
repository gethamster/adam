//! Re-stamping a session after a channel handler selects a new address
//! (`execution/reconcile-session-continuation-token.ts`).

use adam_context::keys::CONTINUATION_TOKEN_KEY;
use adam_context::{ContextReader, ContextReaderExt};
use adam_harness::types::HarnessSession;

/// Adopts the context's current continuation token onto the session.
pub fn reconcile_session_continuation_token(
    ctx: &(impl ContextReader + ?Sized),
    session: &HarnessSession,
) -> HarnessSession {
    match ctx.get(&CONTINUATION_TOKEN_KEY) {
        Some(next) if *next != session.continuation_token => HarnessSession {
            continuation_token: next.clone(),
            ..session.clone()
        },
        _ => session.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::ContextContainer;

    #[test]
    fn adopts_a_newly_selected_address() {
        let mut ctx = ContextContainer::new();
        let session = HarnessSession {
            continuation_token: "slack:thread-1".into(),
            ..Default::default()
        };
        assert_eq!(
            reconcile_session_continuation_token(&ctx, &session).continuation_token,
            "slack:thread-1"
        );
        ctx.set(&CONTINUATION_TOKEN_KEY, "slack:thread-2".to_string());
        assert_eq!(
            reconcile_session_continuation_token(&ctx, &session).continuation_token,
            "slack:thread-2"
        );
    }

    /// eve: "returns the same session when no token write happened during the step".
    #[test]
    fn returns_the_same_session_when_no_token_write_happened_during_the_step() {
        let ctx = ContextContainer::new();
        let session = HarnessSession {
            continuation_token: "slack:C123:".into(),
            ..Default::default()
        };
        assert_eq!(
            reconcile_session_continuation_token(&ctx, &session),
            session
        );
    }

    /// eve: "returns the same session when the live token matches the session token".
    #[test]
    fn returns_the_same_session_when_the_live_token_matches_the_session_token() {
        let mut ctx = ContextContainer::new();
        ctx.set(&CONTINUATION_TOKEN_KEY, "slack:C123:".to_string());
        let session = HarnessSession {
            continuation_token: "slack:C123:".into(),
            ..Default::default()
        };
        assert_eq!(
            reconcile_session_continuation_token(&ctx, &session),
            session
        );
    }

    /// eve: "re-stamps the session's continuation token when a handler called
    /// continuation.alias". The session handle's `continuation.alias(...)` writes through to
    /// `ContinuationTokenKey` during the step; after the step, reconcile picks the new token up
    /// and stamps it onto the `HarnessSession` the workflow body reads back.
    #[test]
    fn re_stamps_the_sessions_continuation_token_when_a_handler_called_continuation_alias() {
        let mut ctx = ContextContainer::new();
        ctx.set(
            &CONTINUATION_TOKEN_KEY,
            "slack:C123:1800000000.123456".to_string(),
        );
        let session = HarnessSession {
            continuation_token: "slack:C123:".into(),
            session_id: "session_test".into(),
            ..Default::default()
        };

        let next = reconcile_session_continuation_token(&ctx, &session);

        assert_ne!(next, session);
        assert_eq!(next.continuation_token, "slack:C123:1800000000.123456");
        // Every other field is preserved.
        assert_eq!(next.session_id, session.session_id);
        assert_eq!(next.agent, session.agent);
        assert_eq!(next.compaction, session.compaction);
        assert_eq!(next.history, session.history);
    }
}
