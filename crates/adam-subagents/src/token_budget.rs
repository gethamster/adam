//! Refusing unresolved numeric child funding when using authored session usage policies.

use adam_harness::types::HarnessSession;
use adam_session::error::{SessionError, SessionResult};

/// Requires a checkpoint with no unresolved legacy numeric funding.
///
/// Empty maps contain no grant. A malformed or nonempty map cannot prove that an old grant
/// settled, and a persisted top-up must not be turned into an unfunded or zero answer.
/// The Session owner normalizes proven inactive fields only after reconstructing its policy.
pub(crate) fn require_policy_checkpoint(session: &HarnessSession) -> SessionResult<()> {
    for key in ["eve.harness.childReservations", "eve.harness.fundedCalls"] {
        if let Some(value) = session.state_value(key)
            && !value.as_object().is_some_and(|entries| entries.is_empty())
        {
            return Err(SessionError::UnsupportedCheckpoint);
        }
    }
    if session.state_value("eve.harness.allowanceTopUp").is_some() {
        return Err(SessionError::UnsupportedCheckpoint);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unresolved_funding_refuses_without_dropping_its_owner_state() {
        let session = HarnessSession::default().with_state_entry(
            "eve.harness.fundedCalls",
            json!({"operation-1":{"callId":"call-1","childSessionId":"child-1"}}),
        );
        let original = session.clone();
        assert!(matches!(
            require_policy_checkpoint(&session),
            Err(SessionError::UnsupportedCheckpoint)
        ));
        assert_eq!(session, original);
    }

    #[test]
    fn malformed_funding_cannot_be_read_as_an_empty_grant() {
        for value in [json!(null), json!([]), json!(false)] {
            let session =
                HarnessSession::default().with_state_entry("eve.harness.childReservations", value);
            assert!(matches!(
                require_policy_checkpoint(&session),
                Err(SessionError::UnsupportedCheckpoint)
            ));
        }
    }
}
