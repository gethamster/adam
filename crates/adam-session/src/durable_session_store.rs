//! The durable session checkpoint (`execution/durable-session-store.ts`).
//!
//! `DurableSessionState` is the one value the session workflow carries between steps: the
//! session snapshot plus the small projections the workflow body needs without taking a step
//! boundary (identity, continuation token, `hasProxyInputRequests`, `emissionState`).

use adam_context::emission_state::{HarnessEmissionState, get_harness_emission_state};
use adam_definitions::sandbox::SandboxBackendSessionState;
use adam_harness::proxy_input_requests::has_proxy_input_requests;
use adam_harness::types::{HarnessSession, SessionLimits, SessionStateMap};
use adam_protocol::{JsonObject, ModelMessage};
use serde::{Deserialize, Serialize};

use crate::error::{SessionError, SessionResult};

/// Explicit checkpoint contract shared by deployment handoffs.
pub const DURABLE_SESSION_VERSION: u32 = 1;

/// Compaction measurements persisted alongside the snapshot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableCompaction {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_known_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_known_prompt_message_count: Option<usize>,
}

/// The last applied system-prompt snapshot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DurableSessionAgent {
    pub system: String,
}

/// Durable projection of [`HarnessSession`] embedded in state snapshots.
///
/// Omits `agent.modelReference`, `agent.tools`, `agent.compactionModelReference` and the
/// compaction thresholds: those are rebuilt every turn from the current deployment's turn agent
/// by [`crate::session::hydrate_durable_session`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableSession {
    pub session_id: String,
    /// Top user-facing session id in the dispatch chain; absent for a top-level session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_session_id: Option<String>,
    pub continuation_token: String,
    #[serde(default)]
    pub history: Vec<ModelMessage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limits: Option<SessionLimits>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<SessionStateMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_state: Option<SandboxBackendSessionState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub agent: DurableSessionAgent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<DurableCompaction>,
}

/// Session program memory persisted atomically with workflow step results.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DurableSessionSnapshot {
    pub session: DurableSession,
}

/// Serializable handle to a durable session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DurableSessionState {
    pub version: u32,
    pub session_id: String,
    pub continuation_token: String,
    pub has_proxy_input_requests: bool,
    pub emission_state: HarnessEmissionState,
    pub snapshot: DurableSessionSnapshot,
}

impl DurableSessionState {
    /// The embedded session snapshot (`state.snapshot.session`).
    pub fn session(&self) -> &DurableSession {
        &self.snapshot.session
    }
    /// The embedded session's authored state map.
    pub fn session_state(&self) -> Option<&SessionStateMap> {
        self.snapshot.session.state.as_ref()
    }
}

/// Reads only the embedded checkpoint; no stream or migration fallback exists.
pub fn read_durable_session(state: &DurableSessionState) -> SessionResult<DurableSession> {
    if state.version != DURABLE_SESSION_VERSION {
        return Err(SessionError::UnsupportedCheckpoint);
    }
    Ok(state.snapshot.session.clone())
}

/// Creates the projected [`DurableSessionState`] for one harness session.
pub fn create_durable_session_state(session: &HarnessSession) -> DurableSessionState {
    project_durable_session_state(&crate::session::project_to_durable_session(session))
}

/// Replaces session program memory and refreshes its workflow projections.
pub fn replace_durable_session_snapshot(
    state: &DurableSessionState,
    session: &DurableSession,
) -> DurableSessionState {
    let projected = project_durable_session_state(session);
    DurableSessionState {
        version: state.version,
        ..projected
    }
}

fn project_durable_session_state(session: &DurableSession) -> DurableSessionState {
    DurableSessionState {
        version: DURABLE_SESSION_VERSION,
        session_id: session.session_id.clone(),
        continuation_token: session.continuation_token.clone(),
        has_proxy_input_requests: has_proxy_input_requests(session.state.as_ref()),
        emission_state: get_harness_emission_state(session.state.as_ref()),
        snapshot: DurableSessionSnapshot {
            session: session.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session() -> HarnessSession {
        HarnessSession {
            session_id: "sess_1".into(),
            continuation_token: "http:1".into(),
            ..Default::default()
        }
    }

    #[test]
    fn projects_and_reads_the_embedded_checkpoint() {
        let state = create_durable_session_state(&session());
        assert_eq!(state.version, DURABLE_SESSION_VERSION);
        assert_eq!(state.session_id, "sess_1");
        assert_eq!(state.continuation_token, "http:1");
        assert!(!state.has_proxy_input_requests);
        let durable = read_durable_session(&state).unwrap();
        assert_eq!(durable.session_id, "sess_1");
    }

    #[test]
    fn rejects_an_unsupported_checkpoint_version() {
        let mut state = create_durable_session_state(&session());
        state.version = 2;
        assert!(matches!(
            read_durable_session(&state),
            Err(SessionError::UnsupportedCheckpoint)
        ));
    }

    #[test]
    fn replaces_the_snapshot_and_refreshes_projections() {
        let state = create_durable_session_state(&session());
        let next = DurableSession {
            continuation_token: "http:2".into(),
            ..state.session().clone()
        };
        let replaced = replace_durable_session_snapshot(&state, &next);
        assert_eq!(replaced.continuation_token, "http:2");
        assert_eq!(replaced.session().continuation_token, "http:2");
    }
}
