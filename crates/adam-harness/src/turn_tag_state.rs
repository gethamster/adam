//! Token-usage accumulator for `$eve.*` tags and session limits (`harness/turn-tag-state.ts`).

use adam_protocol::TokenUsage;
use serde::{Deserialize, Serialize};

use crate::session_usage_limits::{
    RemainingUsageQuota, SessionRuntimeUsageLimits, SessionUsageAmounts,
    SessionUsageLimitViolation, find_runtime_usage_limit_violation, grant_runtime_usage_limits,
    remaining_runtime_usage_quota, resolve_runtime_usage_limits,
};
use crate::types::{HarnessSession, SessionLimits, SessionStateMap, state_entry};

pub const HARNESS_TURN_USAGE_STATE_KEY: &str = "eve.harness.turnUsage";
pub const REPORTED_SESSION_USAGE_STATE_KEY: &str = "eve.harness.reportedSessionUsage";
pub const SESSION_RUNTIME_USAGE_LIMIT_KEY: &str = "eve.harness.sessionRuntimeTokenLimit";

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageTotals {
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub cost_usd: f64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub saw_cost: bool,
}

/// One step's usage contribution; every field optional.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TokenUsageDelta {
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
}

impl TokenUsageDelta {
    pub fn is_empty(&self) -> bool {
        *self == TokenUsageDelta::default()
    }
    pub fn from_token_usage(usage: &TokenUsage) -> Self {
        TokenUsageDelta {
            cache_read_tokens: Some(usage.cache_read_tokens),
            cache_write_tokens: Some(usage.cache_write_tokens),
            cost_usd: usage.cost_usd,
            input_tokens: Some(usage.input_tokens),
            output_tokens: Some(usage.output_tokens),
        }
    }
}

/// Rolling token usage for the durable session and the in-flight turn.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnUsageState {
    #[serde(flatten)]
    pub turn: TokenUsageTotals,
    pub session: TokenUsageTotals,
    pub turn_id: String,
}

pub fn get_turn_usage_state(state: Option<&SessionStateMap>) -> Option<TurnUsageState> {
    serde_json::from_value(state_entry(state, HARNESS_TURN_USAGE_STATE_KEY)?.clone()).ok()
}

pub fn get_session_token_usage(session: &HarnessSession) -> TokenUsageTotals {
    get_turn_usage_state(session.state.as_ref())
        .map(|state| state.session)
        .unwrap_or_default()
}

/// Projects totals down to the cross-cutting `TokenUsage` shape.
pub fn to_usage(totals: &TokenUsageTotals) -> TokenUsage {
    TokenUsage {
        cache_read_tokens: totals.cache_read_tokens,
        cache_write_tokens: totals.cache_write_tokens,
        cost_usd: totals.saw_cost.then_some(totals.cost_usd),
        input_tokens: totals.input_tokens,
        output_tokens: totals.output_tokens,
    }
}

fn usage_amounts(totals: &TokenUsageTotals) -> SessionUsageAmounts {
    SessionUsageAmounts {
        cost_usd: totals.saw_cost.then_some(totals.cost_usd),
        input_tokens: totals.input_tokens,
        output_tokens: totals.output_tokens,
    }
}

/// The lifetime-usage ceilings currently in force, per axis.
pub fn get_session_runtime_usage_limits(session: &HarnessSession) -> SessionRuntimeUsageLimits {
    let stored: Option<SessionRuntimeUsageLimits> = session
        .state_value(SESSION_RUNTIME_USAGE_LIMIT_KEY)
        .and_then(|value| serde_json::from_value(value.clone()).ok());
    resolve_runtime_usage_limits(
        &configured_session_usage_limits(session.limits.as_ref()),
        stored.as_ref(),
    )
}

/// Bumps the runtime usage limits after the user grants a continuation.
pub fn bump_session_runtime_usage_limits(session: &HarnessSession) -> HarnessSession {
    let usage = get_session_token_usage(session);
    let bumped = grant_runtime_usage_limits(
        &configured_session_usage_limits(session.limits.as_ref()),
        &usage_amounts(&usage),
    );
    session.with_state_entry(
        SESSION_RUNTIME_USAGE_LIMIT_KEY,
        serde_json::to_value(bumped).expect("serializes"),
    )
}

/// Remaining lifetime usage quota under the runtime limits, per axis.
pub fn get_session_remaining_usage_quota(session: &HarnessSession) -> RemainingUsageQuota {
    let usage = get_session_token_usage(session);
    let runtime = get_session_runtime_usage_limits(session);
    remaining_runtime_usage_quota(&runtime, &usage_amounts(&usage))
}

pub fn get_session_usage_limit_violation(
    session: &HarnessSession,
) -> Option<SessionUsageLimitViolation> {
    let usage = get_session_token_usage(session);
    let runtime = get_session_runtime_usage_limits(session);
    find_runtime_usage_limit_violation(
        &configured_session_usage_limits(session.limits.as_ref()),
        &runtime,
        &usage_amounts(&usage),
    )
}

fn configured_session_usage_limits(limits: Option<&SessionLimits>) -> SessionRuntimeUsageLimits {
    SessionRuntimeUsageLimits {
        cost_usd: limits.and_then(|l| l.max_token_cost_usd_per_session),
        input_tokens: limits.and_then(|l| l.max_input_tokens_per_session),
        output_tokens: limits.and_then(|l| l.max_output_tokens_per_session),
    }
}

/// Takes the session-usage delta accumulated since the previous take and marks it reported.
pub fn take_session_usage_delta(session: &HarnessSession) -> (TokenUsage, HarnessSession) {
    let totals = get_session_token_usage(session);
    let reported: TokenUsageTotals = session
        .state_value(REPORTED_SESSION_USAGE_STATE_KEY)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default();
    let delta = TokenUsage {
        cache_read_tokens: totals
            .cache_read_tokens
            .saturating_sub(reported.cache_read_tokens),
        cache_write_tokens: totals
            .cache_write_tokens
            .saturating_sub(reported.cache_write_tokens),
        cost_usd: (totals.saw_cost || reported.saw_cost)
            .then_some(totals.cost_usd - reported.cost_usd),
        input_tokens: totals.input_tokens.saturating_sub(reported.input_tokens),
        output_tokens: totals.output_tokens.saturating_sub(reported.output_tokens),
    };
    (
        delta,
        session.with_state_entry(
            REPORTED_SESSION_USAGE_STATE_KEY,
            serde_json::to_value(totals).expect("serializes"),
        ),
    )
}

pub fn set_turn_usage_state(session: &HarnessSession, next: &TurnUsageState) -> HarnessSession {
    session.with_state_entry(
        HARNESS_TURN_USAGE_STATE_KEY,
        serde_json::to_value(next).expect("serializes"),
    )
}

/// Folds one step's usage into the running per-turn totals; a different `turn_id` starts at zero.
pub fn accumulate_turn_usage(
    previous: Option<&TurnUsageState>,
    turn_id: &str,
    usage: Option<&TokenUsageDelta>,
) -> TurnUsageState {
    let delta = to_token_usage_delta(usage);
    let previous_session = previous.map(|p| p.session).unwrap_or_default();
    let turn_base = match previous {
        Some(previous) if previous.turn_id == turn_id => previous.turn,
        _ => TokenUsageTotals::default(),
    };
    TurnUsageState {
        turn: add_token_usage(&turn_base, &delta),
        turn_id: turn_id.to_string(),
        session: add_token_usage(&previous_session, &delta),
    }
}

/// Folds a delegated child session's reported totals into the parent's session totals only.
pub fn accumulate_session_usage(
    previous: Option<&TurnUsageState>,
    usage: &TokenUsageDelta,
) -> TurnUsageState {
    let delta = to_token_usage_delta(Some(usage));
    let base = previous.cloned().unwrap_or_default();
    TurnUsageState {
        session: add_token_usage(&base.session, &delta),
        ..base
    }
}

fn add_token_usage(base: &TokenUsageTotals, delta: &TokenUsageTotals) -> TokenUsageTotals {
    TokenUsageTotals {
        cache_read_tokens: base.cache_read_tokens + delta.cache_read_tokens,
        cache_write_tokens: base.cache_write_tokens + delta.cache_write_tokens,
        cost_usd: base.cost_usd + delta.cost_usd,
        input_tokens: base.input_tokens + delta.input_tokens,
        output_tokens: base.output_tokens + delta.output_tokens,
        saw_cost: base.saw_cost || delta.saw_cost,
    }
}

fn to_token_usage_delta(usage: Option<&TokenUsageDelta>) -> TokenUsageTotals {
    let Some(usage) = usage else {
        return TokenUsageTotals::default();
    };
    TokenUsageTotals {
        cache_read_tokens: usage.cache_read_tokens.unwrap_or(0),
        cache_write_tokens: usage.cache_write_tokens.unwrap_or(0),
        cost_usd: usage.cost_usd.unwrap_or(0.0),
        input_tokens: usage.input_tokens.unwrap_or(0),
        output_tokens: usage.output_tokens.unwrap_or(0),
        saw_cost: usage.cost_usd.is_some(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::CompactionConfig;
    use serde_json::json;

    const ZERO_SESSION_USAGE: TokenUsageTotals = TokenUsageTotals {
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        cost_usd: 0.0,
        input_tokens: 0,
        output_tokens: 0,
        saw_cost: false,
    };

    fn make_session(state: Option<SessionStateMap>) -> HarnessSession {
        HarnessSession {
            compaction: CompactionConfig {
                recent_window_size: 4,
                threshold: 1_000_000,
                ..Default::default()
            },
            continuation_token: "ct_test".into(),
            session_id: "wrun_test".into(),
            state,
            ..Default::default()
        }
    }

    fn totals(
        cache_read_tokens: u64,
        cache_write_tokens: u64,
        cost_usd: f64,
        input_tokens: u64,
        output_tokens: u64,
        saw_cost: bool,
    ) -> TokenUsageTotals {
        TokenUsageTotals {
            cache_read_tokens,
            cache_write_tokens,
            cost_usd,
            input_tokens,
            output_tokens,
            saw_cost,
        }
    }

    fn delta(
        cache_read_tokens: Option<u64>,
        cache_write_tokens: Option<u64>,
        cost_usd: Option<f64>,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
    ) -> TokenUsageDelta {
        TokenUsageDelta {
            cache_read_tokens,
            cache_write_tokens,
            cost_usd,
            input_tokens,
            output_tokens,
        }
    }

    /// A state whose turn and session totals are the same lifetime figures.
    fn seeded_state(turn_id: &str, usage: TokenUsageTotals) -> TurnUsageState {
        TurnUsageState {
            turn: usage,
            session: usage,
            turn_id: turn_id.into(),
        }
    }

    mod accumulate_turn_usage {
        use super::*;

        #[test]
        fn starts_from_zero_when_no_previous_state_exists() {
            let next = super::super::accumulate_turn_usage(
                None,
                "turn_0",
                Some(&delta(Some(2), None, None, Some(10), Some(3))),
            );

            assert_eq!(
                next,
                TurnUsageState {
                    turn: totals(2, 0, 0.0, 10, 3, false),
                    session: totals(2, 0, 0.0, 10, 3, false),
                    turn_id: "turn_0".into(),
                }
            );
        }

        #[test]
        fn accumulates_cache_write_tokens_from_normalized_usage() {
            let next = super::super::accumulate_turn_usage(
                None,
                "turn_0",
                Some(&delta(Some(800), Some(200), None, Some(1000), Some(50))),
            );

            assert_eq!(
                next,
                TurnUsageState {
                    turn: totals(800, 200, 0.0, 1000, 50, false),
                    session: totals(800, 200, 0.0, 1000, 50, false),
                    turn_id: "turn_0".into(),
                }
            );
        }

        #[test]
        fn accumulates_gateway_cost_from_normalized_usage() {
            let next = super::super::accumulate_turn_usage(
                None,
                "turn_0",
                Some(&delta(None, None, Some(0.0123), None, None)),
            );

            assert_eq!(
                next,
                TurnUsageState {
                    turn: totals(0, 0, 0.0123, 0, 0, true),
                    session: totals(0, 0, 0.0123, 0, 0, true),
                    turn_id: "turn_0".into(),
                }
            );
        }

        #[test]
        fn sums_into_the_previous_totals_when_the_turn_id_matches() {
            let previous = seeded_state("turn_0", totals(8, 5, 0.01, 100, 50, true));
            let next = super::super::accumulate_turn_usage(
                Some(&previous),
                "turn_0",
                Some(&delta(Some(4), Some(3), Some(0.02), Some(12), Some(7))),
            );

            assert_eq!(next.turn_id, "turn_0");
            assert_eq!(next.turn.cache_read_tokens, 12);
            assert_eq!(next.turn.cache_write_tokens, 8);
            assert_eq!(next.turn.input_tokens, 112);
            assert_eq!(next.turn.output_tokens, 57);
            assert!(next.turn.saw_cost);
            assert!((next.turn.cost_usd - 0.03).abs() < 1e-12);
            assert_eq!(next.session.cache_read_tokens, 12);
            assert_eq!(next.session.cache_write_tokens, 8);
            assert_eq!(next.session.input_tokens, 112);
            assert_eq!(next.session.output_tokens, 57);
            assert!(next.session.saw_cost);
            assert!((next.session.cost_usd - 0.03).abs() < 1e-12);
        }

        #[test]
        fn resets_turn_totals_and_keeps_session_totals_when_the_turn_id_changes() {
            let previous = TurnUsageState {
                turn: totals(8, 5, 0.01, 100, 50, true),
                session: totals(80, 50, 0.05, 1000, 500, true),
                turn_id: "turn_0".into(),
            };
            let next = super::super::accumulate_turn_usage(
                Some(&previous),
                "turn_1",
                Some(&delta(None, None, None, Some(20), Some(5))),
            );

            assert_eq!(
                next,
                TurnUsageState {
                    turn: totals(0, 0, 0.0, 20, 5, false),
                    session: totals(80, 50, 0.05, 1020, 505, true),
                    turn_id: "turn_1".into(),
                }
            );
        }

        #[test]
        fn treats_missing_token_fields_as_zero() {
            let next = super::super::accumulate_turn_usage(
                None,
                "turn_0",
                Some(&TokenUsageDelta::default()),
            );

            assert_eq!(
                next,
                TurnUsageState {
                    turn: ZERO_SESSION_USAGE,
                    session: ZERO_SESSION_USAGE,
                    turn_id: "turn_0".into(),
                }
            );
        }
    }

    mod session_state_round_trip {
        use super::*;

        #[test]
        fn set_turn_usage_state_writes_a_fresh_slot_the_getter_can_read_back() {
            let next = TurnUsageState {
                turn: totals(0, 0, 0.0, 5, 1, false),
                session: totals(0, 0, 0.0, 5, 1, false),
                turn_id: "turn_0".into(),
            };
            let seeded = set_turn_usage_state(&make_session(None), &next);

            assert_eq!(get_turn_usage_state(seeded.state.as_ref()), Some(next));
        }

        #[test]
        fn get_turn_usage_state_returns_none_when_no_state_has_been_stored_yet() {
            assert_eq!(get_turn_usage_state(None), None);
            assert_eq!(get_turn_usage_state(Some(&SessionStateMap::new())), None);
        }

        #[test]
        fn preserves_unrelated_session_state_slots_when_writing() {
            let mut state = SessionStateMap::new();
            state.insert("other".into(), json!("keep me"));
            let seeded = set_turn_usage_state(
                &make_session(Some(state)),
                &seeded_state("turn_0", totals(1, 0, 0.0, 1, 1, false)),
            );

            assert_eq!(
                seeded.state.as_ref().and_then(|state| state.get("other")),
                Some(&json!("keep me"))
            );
        }
    }

    mod session_token_limits {
        use super::*;

        fn with_limits(session: HarnessSession, limits: SessionLimits) -> HarnessSession {
            HarnessSession {
                limits: Some(limits),
                ..session
            }
        }

        #[test]
        fn reads_zero_session_usage_before_token_state_exists() {
            assert_eq!(
                get_session_token_usage(&make_session(None)),
                ZERO_SESSION_USAGE
            );
        }

        #[test]
        fn reports_the_first_exhausted_limit() {
            let session = set_turn_usage_state(
                &make_session(None),
                &seeded_state("turn_0", totals(0, 0, 0.0, 10, 3, false)),
            );
            let cases = [
                (
                    SessionLimits {
                        max_input_tokens_per_session: Some(10),
                        ..Default::default()
                    },
                    SessionUsageLimitViolation::Input {
                        limit: 10,
                        used_tokens: 10,
                    },
                ),
                (
                    SessionLimits {
                        max_output_tokens_per_session: Some(3),
                        ..Default::default()
                    },
                    SessionUsageLimitViolation::Output {
                        limit: 3,
                        used_tokens: 3,
                    },
                ),
            ];
            for (limits, expected) in cases {
                assert_eq!(
                    get_session_usage_limit_violation(&with_limits(session.clone(), limits)),
                    Some(expected)
                );
            }
        }

        #[test]
        fn checks_usage_against_the_bumped_runtime_limit_after_a_grant() {
            let limits = SessionLimits {
                max_input_tokens_per_session: Some(10),
                max_output_tokens_per_session: Some(3),
                ..Default::default()
            };
            let session = with_limits(
                set_turn_usage_state(
                    &make_session(None),
                    &seeded_state("turn_0", totals(0, 0, 0.0, 10, 3, false)),
                ),
                limits,
            );

            assert_eq!(
                get_session_usage_limit_violation(&session),
                Some(SessionUsageLimitViolation::Input {
                    limit: 10,
                    used_tokens: 10,
                })
            );

            let bumped = bump_session_runtime_usage_limits(&session);

            // Both axes bump together so a session near two limits gets one prompt.
            assert_eq!(
                get_session_runtime_usage_limits(&bumped),
                SessionRuntimeUsageLimits {
                    cost_usd: None,
                    input_tokens: Some(20),
                    output_tokens: Some(6),
                }
            );
            assert_eq!(get_session_usage_limit_violation(&bumped), None);

            let later = set_turn_usage_state(
                &bumped,
                &seeded_state("turn_1", totals(0, 0, 0.0, 20, 3, false)),
            );

            // `limit` reports the configured window size; `used_tokens` the lifetime total.
            assert_eq!(
                get_session_usage_limit_violation(&later),
                Some(SessionUsageLimitViolation::Input {
                    limit: 10,
                    used_tokens: 20,
                })
            );
        }

        #[test]
        fn every_grant_moves_the_runtime_limit_even_after_a_large_overshoot() {
            let limits = SessionLimits {
                max_input_tokens_per_session: Some(10),
                ..Default::default()
            };
            // A single model call overshot the 10-token window by several windows.
            let session = with_limits(
                set_turn_usage_state(
                    &make_session(None),
                    &seeded_state("turn_0", totals(0, 0, 0.0, 35, 0, false)),
                ),
                limits,
            );

            assert_eq!(
                get_session_usage_limit_violation(&session),
                Some(SessionUsageLimitViolation::Input {
                    limit: 10,
                    used_tokens: 35,
                })
            );

            // One approval always unblocks: the runtime limit re-anchors to usage + configured
            // limit rather than incrementing by the limit.
            let bumped = bump_session_runtime_usage_limits(&session);
            assert_eq!(
                get_session_runtime_usage_limits(&bumped),
                SessionRuntimeUsageLimits {
                    cost_usd: None,
                    input_tokens: Some(45),
                    output_tokens: None,
                }
            );
            assert_eq!(get_session_usage_limit_violation(&bumped), None);

            // A second grant cycle moves the ceiling again — never idempotent.
            let later = set_turn_usage_state(
                &bumped,
                &seeded_state("turn_1", totals(0, 0, 0.0, 45, 0, false)),
            );
            assert!(get_session_usage_limit_violation(&later).is_some());
            let bumped_again = bump_session_runtime_usage_limits(&later);
            assert_eq!(
                get_session_runtime_usage_limits(&bumped_again),
                SessionRuntimeUsageLimits {
                    cost_usd: None,
                    input_tokens: Some(55),
                    output_tokens: None,
                }
            );
            assert_eq!(get_session_usage_limit_violation(&bumped_again), None);
        }

        #[test]
        fn reports_remaining_quota_from_the_runtime_limit() {
            let session = with_limits(
                set_turn_usage_state(
                    &make_session(None),
                    &seeded_state("turn_0", totals(0, 0, 0.0, 4, 9, false)),
                ),
                SessionLimits {
                    max_input_tokens_per_session: Some(10),
                    ..Default::default()
                },
            );

            assert_eq!(
                get_session_remaining_usage_quota(&session),
                RemainingUsageQuota {
                    cost_usd: None,
                    input_tokens: Some(6),
                    output_tokens: None,
                }
            );
            assert_eq!(
                get_session_remaining_usage_quota(&make_session(None)),
                RemainingUsageQuota::default()
            );
        }
    }

    mod accumulate_session_usage {
        use super::*;

        #[test]
        fn folds_a_childs_totals_into_the_session_without_touching_turn_totals() {
            let previous = accumulate_turn_usage(
                None,
                "turn_1",
                Some(&delta(None, None, None, Some(100), Some(10))),
            );

            let next = super::super::accumulate_session_usage(
                Some(&previous),
                &delta(Some(5), Some(2), None, Some(400), Some(40)),
            );

            // Turn-scoped totals unchanged: the child's spend is not this turn's own
            // model-call spend.
            assert_eq!(next.turn_id, "turn_1");
            assert_eq!(next.turn.input_tokens, 100);
            assert_eq!(next.turn.output_tokens, 10);
            assert_eq!(next.session.cache_read_tokens, 5);
            assert_eq!(next.session.cache_write_tokens, 2);
            assert_eq!(next.session.input_tokens, 500);
            assert_eq!(next.session.output_tokens, 50);
        }

        #[test]
        fn starts_from_zero_when_no_usage_state_exists_yet() {
            let next = super::super::accumulate_session_usage(
                None,
                &delta(None, None, None, Some(400), Some(40)),
            );

            assert_eq!(next.turn.input_tokens, 0);
            assert_eq!(next.session.input_tokens, 400);
            assert_eq!(next.session.output_tokens, 40);
        }
    }
}
