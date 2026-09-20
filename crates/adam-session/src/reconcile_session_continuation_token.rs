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
}
