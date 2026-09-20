//! Serializable sandbox state carried on the harness session across step boundaries
//! (`sandbox/state.ts`).

use adam_definitions::sandbox::SandboxBackendSessionState;
use serde::{Deserialize, Serialize};

/// Alias kept at this layer so [`SandboxState::session`] can describe itself without pulling the
/// backend's public-API spelling into callers that only need the harness-session shape.
pub type SandboxSessionState = SandboxBackendSessionState;

/// Serializable sandbox state carried on the harness session across step boundaries.
///
/// Contains only stable identifiers: live handles stay in the process-level cache
/// ([`crate::ensure::ensure_sandbox_access`]) and are rehydrated per step from the backend.
/// Every agent owns exactly one sandbox, so the state is just a single `initialized` flag and an
/// optional persisted session record.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxState {
    pub initialized: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SandboxSessionState>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_through_json() {
        let state = SandboxState {
            initialized: true,
            session: Some(SandboxSessionState {
                backend_name: "docker".into(),
                metadata: serde_json::Map::new(),
                session_key: "sess-1".into(),
            }),
        };
        let json = serde_json::to_string(&state).unwrap();
        let back: SandboxState = serde_json::from_str(&json).unwrap();
        assert_eq!(state, back);
    }

    #[test]
    fn omits_null_session_when_absent() {
        let state = SandboxState::default();
        let json = serde_json::to_value(&state).unwrap();
        assert_eq!(json, serde_json::json!({ "initialized": false }));
    }
}
