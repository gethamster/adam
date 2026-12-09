//! The durable session checkpoint (`execution/durable-session-store.ts`).
//!
//! `DurableSessionState` is the one value the session workflow carries between steps: the
//! session snapshot plus the small projections the workflow body needs without taking a step
//! boundary (identity, continuation token, `hasProxyInputRequests`, `emissionState`).
//!
//! All 3 `execution/durable-session-store.test.ts` cases are ported in this module's tests.

use adam_context::emission_state::{HarnessEmissionState, get_harness_emission_state};
use adam_definitions::sandbox::SandboxBackendSessionState;
use adam_harness::proxy_input_requests::has_proxy_input_requests;
use adam_harness::types::{HarnessSession, SessionLimits, SessionStateMap};
use adam_protocol::JsonObject;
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
    pub history: adam_harness::session_history::SessionHistory,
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

/// Refuses legacy funding whose settlement cannot be proved from this checkpoint.
/// This does not prune handles or pretend a child replied: even a stale nonempty map is unknown.
pub fn validate_legacy_usage_obligations(session: &DurableSession) -> SessionResult<()> {
    let Some(state) = session.state.as_ref() else {
        return Ok(());
    };
    for key in [
        adam_harness::turn_tag_state::CHILD_RESERVATIONS_STATE_KEY,
        "eve.harness.fundedCalls",
    ] {
        if let Some(value) = state.get(key)
            && !value.as_object().is_some_and(|entries| entries.is_empty())
        {
            tracing::warn!(session_id = %session.session_id, state_key = key,
                "legacy numeric child funding cannot be proved settled; refusing checkpoint");
            return Err(SessionError::UnsupportedCheckpoint);
        }
    }
    if let Some(value) =
        state.get(adam_harness::session_limit_enforcement::ALLOWANCE_TOP_UP_STATE_KEY)
    {
        use adam_harness::session_limit_enforcement::{AllowanceTopUp, AllowanceTopUpPhase};
        let top_up: AllowanceTopUp = serde_json::from_value(value.clone())
            .map_err(|_| SessionError::UnsupportedCheckpoint)?;
        if !matches!(
            top_up.phase,
            AllowanceTopUpPhase::Spent | AllowanceTopUpPhase::Unfunded
        ) {
            tracing::warn!(session_id = %session.session_id,
                "legacy owner-funded top-up is unresolved; refusing checkpoint before dispatch");
            return Err(SessionError::UnsupportedCheckpoint);
        }
    }
    Ok(())
}

/// Normalizes only known inactive numeric slots after the caller reconstructed current policy.
/// Raw/reporting usage, pending inputs and native task ownership are preserved byte-for-byte.
pub(crate) fn normalize_session_usage_checkpoint(
    session: &DurableSession,
) -> SessionResult<DurableSession> {
    validate_legacy_usage_obligations(session)?;
    let mut state = session.state.clone();
    if let Some(state) = state.as_mut() {
        if let Some(value) =
            state.get(adam_harness::turn_tag_state::SESSION_RUNTIME_USAGE_LIMIT_KEY)
        {
            let limits: adam_harness::session_usage_limits::SessionRuntimeUsageLimits =
                serde_json::from_value(value.clone())
                    .map_err(|_| SessionError::UnsupportedCheckpoint)?;
            if limits
                .cost_usd
                .is_some_and(|cost| !cost.is_finite() || cost < 0.0)
            {
                return Err(SessionError::UnsupportedCheckpoint);
            }
        }
        // Checked state is authority; a present malformed usage slot must never become zero.
        adam_harness::turn_tag_state::try_get_turn_usage_state(Some(state))?;
        for key in [
            adam_harness::turn_tag_state::SESSION_RUNTIME_USAGE_LIMIT_KEY,
            adam_harness::turn_tag_state::CHILD_RESERVATIONS_STATE_KEY,
            adam_harness::session_limit_enforcement::ALLOWANCE_TOP_UP_STATE_KEY,
            "eve.harness.fundedCalls",
        ] {
            state.remove(key);
        }
    }
    Ok(DurableSession {
        limits: None,
        state,
        ..session.clone()
    })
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

    /// Port of eve's "embeds the durable session and its workflow projections together".
    #[test]
    fn embeds_the_durable_session_and_its_workflow_projections_together() {
        use adam_compiler::manifest::CompiledRuntimeModelReference;
        use adam_context::keys::RuntimeModelReference;
        use adam_definitions::agent::ModelRouting;
        use adam_harness::types::{CompactionConfig, SessionAgent, SessionToolDefinition};

        fn model(id: &str) -> RuntimeModelReference {
            RuntimeModelReference {
                model: CompiledRuntimeModelReference {
                    id: id.into(),
                    routing: ModelRouting::External {
                        provider: "test".into(),
                    },
                    context_window_tokens: Some(200_000),
                    max_output_tokens: None,
                    provider_options: None,
                    prompt_cache_ttl: None,
                    source: None,
                },
                reasoning: None,
            }
        }

        let session = HarnessSession {
            agent: SessionAgent {
                compaction_model_reference: Some(model("compaction-model")),
                model_reference: Some(model("test-model")),
                system: "test system".into(),
                tools: vec![SessionToolDefinition {
                    name: "test".into(),
                    description: String::new(),
                    input_schema: Some(
                        serde_json::json!({ "type": "object" })
                            .as_object()
                            .cloned()
                            .unwrap(),
                    ),
                    output_schema: None,
                    extra: JsonObject::new(),
                }],
                ..SessionAgent::default()
            },
            compaction: CompactionConfig {
                last_known_input_tokens: Some(100),
                last_known_prompt_message_count: Some(3),
                recent_window_size: 10,
                threshold: 180_000,
                threshold_percent: None,
            },
            continuation_token: "alias".into(),
            history: vec![adam_protocol::ModelMessage::User {
                content: adam_protocol::UserMessageContent::Text("hi".into()),
                kind: Some(adam_protocol::UserMessageKind::User),
                metadata: None,
                provider_options: None,
            }]
            .into(),
            session_id: "session".into(),
            ..HarnessSession::default()
        };

        let state = create_durable_session_state(&session);

        assert_eq!(state.version, DURABLE_SESSION_VERSION);
        assert_eq!(state.session_id, "session");
        assert_eq!(state.continuation_token, "alias");
        assert!(!state.has_proxy_input_requests);
        assert_eq!(state.emission_state, HarnessEmissionState::default());
        assert_eq!(
            state.snapshot,
            DurableSessionSnapshot {
                session: crate::session::project_to_durable_session(&session),
            }
        );
        // eve's `toBe`: reading the checkpoint returns the embedded snapshot itself.
        assert_eq!(&read_durable_session(&state).unwrap(), state.session());
        assert_eq!(
            state.session().agent,
            DurableSessionAgent {
                system: "test system".into(),
            }
        );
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
    #[test]
    fn normalization_preserves_raw_usage_reporting_and_pending_owner_state() {
        use adam_harness::turn_tag_state::{
            HARNESS_TURN_USAGE_STATE_KEY, REPORTED_SESSION_USAGE_STATE_KEY,
            SESSION_RUNTIME_USAGE_LIMIT_KEY, TokenUsageTotals, TurnUsageState,
        };
        let totals = TokenUsageTotals {
            input_tokens: 40,
            cache_read_tokens: 10,
            ..Default::default()
        };
        let usage = serde_json::to_value(TurnUsageState {
            session: totals,
            turn: totals,
            turn_id: "owner-turn".into(),
            ..Default::default()
        })
        .unwrap();
        let reported = serde_json::to_value(totals).unwrap();
        let mut state = SessionStateMap::new();
        state.insert(HARNESS_TURN_USAGE_STATE_KEY.into(), usage.clone());
        state.insert(REPORTED_SESSION_USAGE_STATE_KEY.into(), reported.clone());
        state.insert(
            SESSION_RUNTIME_USAGE_LIMIT_KEY.into(),
            serde_json::json!({"inputTokens": 100}),
        );
        state.insert(
            "eve.harness.childReservations".into(),
            serde_json::json!({}),
        );
        state.insert("eve.harness.fundedCalls".into(), serde_json::json!({}));
        state.insert(
            "owner-state".into(),
            serde_json::json!({"callId":"actual-call","pending":true}),
        );
        let original = DurableSession {
            state: Some(state),
            limits: Some(SessionLimits::default()),
            ..Default::default()
        };
        let normalized = normalize_session_usage_checkpoint(&original).unwrap();
        assert!(normalized.limits.is_none());
        let state = normalized.state.unwrap();
        assert_eq!(state.get(HARNESS_TURN_USAGE_STATE_KEY), Some(&usage));
        assert_eq!(state.get(REPORTED_SESSION_USAGE_STATE_KEY), Some(&reported));
        assert_eq!(
            state.get("owner-state"),
            original.state.as_ref().unwrap().get("owner-state")
        );
        assert!(!state.contains_key(SESSION_RUNTIME_USAGE_LIMIT_KEY));
        assert!(
            original
                .state
                .as_ref()
                .unwrap()
                .contains_key(SESSION_RUNTIME_USAGE_LIMIT_KEY)
        );
    }

    #[test]
    fn active_or_malformed_legacy_funding_refuses_without_erasing_obligations() {
        for (key, value) in [
            (
                "eve.harness.childReservations",
                serde_json::json!({"operation":{"inputTokens":10}}),
            ),
            (
                "eve.harness.fundedCalls",
                serde_json::json!({"operation":{"callId":"call","childSessionId":"child"}}),
            ),
            ("eve.harness.fundedCalls", serde_json::json!(null)),
            (
                "eve.harness.allowanceTopUp",
                serde_json::json!({"callId":"call","phase":"funding"}),
            ),
        ] {
            let original = DurableSession {
                state: Some([(key.into(), value)].into_iter().collect()),
                ..Default::default()
            };
            let before = original.clone();
            assert!(matches!(
                normalize_session_usage_checkpoint(&original),
                Err(SessionError::UnsupportedCheckpoint)
            ));
            assert_eq!(original, before);
        }
    }

    #[test]
    fn present_malformed_usage_is_not_an_empty_initial_window() {
        let original = DurableSession {
            state: Some(
                [(
                    "eve.harness.turnUsage".into(),
                    serde_json::json!({"session": false}),
                )]
                .into_iter()
                .collect(),
            ),
            ..Default::default()
        };
        assert!(normalize_session_usage_checkpoint(&original).is_err());
    }
}
