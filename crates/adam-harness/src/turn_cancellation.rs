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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorShape;

    fn wrap(message: &str, cause: HarnessError) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            message: message.into(),
            cause: Some(Box::new(cause)),
            ..Default::default()
        })
    }

    // --- TurnCancelledError ---

    #[test]
    fn carries_the_stable_name_and_a_default_message() {
        let error = HarnessError::turn_cancelled();
        assert_eq!(
            error.link().name.as_deref(),
            Some(TURN_CANCELLED_ERROR_NAME)
        );
        assert_eq!(error.to_string(), "The turn was cancelled.");
        assert!(error.cause().is_none());
    }

    // --- isTurnCancellation ---

    #[test]
    fn matches_the_canonical_error_and_name_preserving_copies() {
        assert!(is_turn_cancellation(&HarnessError::turn_cancelled()));

        let copy = HarnessError::Shape(ErrorShape {
            name: Some(TURN_CANCELLED_ERROR_NAME.into()),
            message: "The turn was cancelled.".into(),
            ..Default::default()
        });
        assert!(is_turn_cancellation(&copy));
    }

    #[test]
    fn walks_the_cause_chain() {
        let wrapped = wrap("model call failed", HarnessError::turn_cancelled());
        assert!(is_turn_cancellation(&wrapped));

        let deep = wrap("outer", wrap("inner", wrapped));
        assert!(is_turn_cancellation(&deep));
    }

    #[test]
    fn does_not_match_generic_abort_shapes() {
        assert!(!is_turn_cancellation(&HarnessError::message("aborted")));
        assert!(!is_turn_cancellation(&HarnessError::Shape(ErrorShape {
            name: Some("AbortError".into()),
            message: "aborted".into(),
            ..Default::default()
        })));
        assert!(!is_turn_cancellation(&HarnessError::Shape(ErrorShape {
            name: Some("TimeoutError".into()),
            message: "timeout".into(),
            ..Default::default()
        })));
        assert!(!is_turn_cancellation(&HarnessError::message(
            TURN_CANCELLED_ERROR_NAME
        )));
    }

    // --- SessionLimitDeclinedError ---

    #[test]
    fn a_session_limit_decline_is_a_turn_cancellation_carrying_the_marker() {
        let error = HarnessError::session_limit_declined();
        // Keeps the canonical name so every existing cancellation check matches.
        assert_eq!(
            error.link().name.as_deref(),
            Some(TURN_CANCELLED_ERROR_NAME)
        );
        assert!(is_turn_cancellation(&error));
        assert!(is_session_limit_decline(&error));
    }

    // --- isSessionLimitDecline ---

    #[test]
    fn walks_the_cause_chain_and_ignores_plain_cancellations() {
        assert!(is_session_limit_decline(&wrap(
            "outer",
            HarnessError::session_limit_declined()
        )));
        assert!(!is_session_limit_decline(&HarnessError::turn_cancelled()));
        assert!(!is_session_limit_decline(&HarnessError::message("boom")));
    }

    // --- throwIfTurnAborted ---

    #[test]
    fn is_a_no_op_for_a_missing_or_live_signal() {
        assert!(throw_if_turn_aborted(None).is_ok());
        assert!(throw_if_turn_aborted(Some(&CancelToken::new())).is_ok());
    }

    #[test]
    fn normalizes_an_aborted_signal_to_the_canonical_error() {
        let token = CancelToken::new();
        token.cancel();
        let error = throw_if_turn_aborted(Some(&token)).expect_err("cancelled");
        assert!(is_turn_cancellation(&error));
        assert!(!is_session_limit_decline(&error));
        assert_eq!(error.to_string(), "The turn was cancelled.");
    }
}
