//! Turn cancellation errors (`harness/turn-cancellation.ts`).

use adam_definitions::context::CancelToken;

use crate::error::{HarnessError, HarnessResult, TURN_CANCELLED_ERROR_NAME};

/// True when the error, or one of its causes, marks a session-limit decline.
pub fn is_session_limit_decline(error: &HarnessError) -> bool {
    error.chain().any(|link| {
        matches!(
            link,
            HarnessError::TurnCancelled {
                session_limit_declined: true,
                ..
            }
        )
    })
}

/// True when the error, or one of its causes, is a `TurnCancelledError`.
pub fn is_turn_cancellation(error: &HarnessError) -> bool {
    error
        .links()
        .iter()
        .any(|link| link.name.as_deref() == Some(TURN_CANCELLED_ERROR_NAME))
}

/// Throws when the turn signal has aborted.
pub fn throw_if_turn_aborted(abort: Option<&CancelToken>) -> HarnessResult<()> {
    match abort {
        Some(token) if token.is_cancelled() => Err(HarnessError::turn_cancelled()),
        _ => Ok(()),
    }
}
