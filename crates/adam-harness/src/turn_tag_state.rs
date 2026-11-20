//! Token-usage accumulator for `$eve.*` tags and session limits (`harness/turn-tag-state.ts`).

use std::collections::BTreeMap;

use adam_protocol::TokenUsage;
use serde::{Deserialize, Serialize};

use crate::error::{HarnessError, HarnessResult};
use crate::handles::query::read_agent_handles;
use crate::handles::store::AgentHandle;

use crate::session_usage_limits::{
    RemainingUsageQuota, SessionRuntimeUsageLimits, SessionUsageAmounts,
    SessionUsageLimitViolation, find_runtime_usage_limit_violation, grant_runtime_usage_limits,
    remaining_runtime_usage_quota, resolve_runtime_usage_limits,
};
use crate::types::{HarnessSession, SessionLimits, SessionStateMap, state_entry};

pub const HARNESS_TURN_USAGE_STATE_KEY: &str = "eve.harness.turnUsage";
pub const REPORTED_SESSION_USAGE_STATE_KEY: &str = "eve.harness.reportedSessionUsage";
pub const SESSION_RUNTIME_USAGE_LIMIT_KEY: &str = "eve.harness.sessionRuntimeTokenLimit";
/// Token allowances a parent holds for its admitted local children, keyed by agent operation id.
pub const CHILD_RESERVATIONS_STATE_KEY: &str = "eve.harness.childReservations";

/// The allowance one admitted local child holds against its parent's limits. An axis is reserved
/// only when the parent caps it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChildReservation {
    #[serde(flatten)]
    pub amounts: SessionRuntimeUsageLimits,
    /// The child already received its one owner top-up.
    #[serde(default)]
    pub topped_up: bool,
    /// Reserved when a parked child was resumed; the child receives it as its first top-up.
    #[serde(default)]
    pub undelivered: bool,
}

/// Why an amount is reserved for a child operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildReservationKind {
    /// A fresh child, started on this amount as its ceiling.
    Admission,
    /// A resumed child, which receives this amount from its first top-up request.
    Resume,
    /// The resume amount handed to the child; its one ceiling top-up stays available.
    Delivery,
    /// The child's one top-up, delivered now.
    TopUp,
}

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

/// The raw lifetime snapshot accepted for the current usage window.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionUsageWindow {
    pub start: TokenUsageTotals,
    pub index: u64,
}

/// Rolling token usage for the durable session and the in-flight turn.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnUsageState {
    #[serde(flatten)]
    pub turn: TokenUsageTotals,
    pub session: TokenUsageTotals,
    pub turn_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_window: Option<SessionUsageWindow>,
}

pub fn get_turn_usage_state(state: Option<&SessionStateMap>) -> Option<TurnUsageState> {
    serde_json::from_value(state_entry(state, HARNESS_TURN_USAGE_STATE_KEY)?.clone()).ok()
}

/// Reads budget authority without treating malformed persisted usage as an empty session.
pub fn try_get_turn_usage_state(state: Option<&SessionStateMap>) -> HarnessResult<TurnUsageState> {
    let Some(value) = state_entry(state, HARNESS_TURN_USAGE_STATE_KEY) else {
        return Ok(TurnUsageState::default());
    };
    if value
        .get("usageWindow")
        .is_some_and(serde_json::Value::is_null)
    {
        return Err(invalid_usage_window());
    }
    let usage: TurnUsageState =
        serde_json::from_value(value.clone()).map_err(|_| invalid_usage_window())?;
    if !usage.turn.cost_usd.is_finite()
        || !usage.session.cost_usd.is_finite()
        || usage.turn.cost_usd < 0.0
        || usage.session.cost_usd < 0.0
    {
        return Err(invalid_usage_window());
    }
    if let Some(window) = &usage.usage_window {
        validate_session_usage_window(&usage.session, window)?;
    }
    Ok(usage)
}

fn invalid_usage_window() -> HarnessError {
    HarnessError::type_error("The stored session usage window is invalid.")
}

pub fn validate_session_usage_window(
    total: &TokenUsageTotals,
    window: &SessionUsageWindow,
) -> HarnessResult<()> {
    let start = &window.start;
    if window.index == 0
        || !total.cost_usd.is_finite()
        || !start.cost_usd.is_finite()
        || start.cost_usd < 0.0
        || start.cache_read_tokens > total.cache_read_tokens
        || start.cache_write_tokens > total.cache_write_tokens
        || start.input_tokens > total.input_tokens
        || start.output_tokens > total.output_tokens
        || start.cost_usd > total.cost_usd
        || (start.saw_cost && !total.saw_cost)
    {
        return Err(invalid_usage_window());
    }
    Ok(())
}

/// Computes a grant from the original input checkpoint, before failed-attempt usage adoption.
/// This is data only: the caller must first resolve an owned human budget answer.
pub fn approved_session_usage_window(
    state: Option<&SessionStateMap>,
) -> HarnessResult<SessionUsageWindow> {
    let usage = try_get_turn_usage_state(state)?;
    let index = usage
        .usage_window
        .as_ref()
        .map_or(0, |window| window.index)
        .checked_add(1)
        .ok_or_else(invalid_usage_window)?;
    Ok(SessionUsageWindow {
        start: usage.session,
        index,
    })
}

/// Updates only the approved baseline; raw and reported usage remain unchanged.
pub fn set_session_usage_window(
    session: &HarnessSession,
    window: SessionUsageWindow,
) -> HarnessResult<HarnessSession> {
    let usage = try_get_turn_usage_state(session.state.as_ref())?;
    validate_session_usage_window(&usage.session, &window)?;
    if usage.usage_window.as_ref() == Some(&window) {
        return Ok(session.clone());
    }
    let expected_index = usage
        .usage_window
        .as_ref()
        .map_or(0, |current| current.index)
        .checked_add(1)
        .ok_or_else(invalid_usage_window)?;
    if window.index != expected_index {
        return Err(invalid_usage_window());
    }
    let next = TurnUsageState {
        usage_window: Some(window),
        ..usage
    };
    Ok(set_turn_usage_state(session, &next))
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

/// Remaining lifetime usage quota under the runtime limits, per axis, net of live child
/// reservations.
pub fn get_session_remaining_usage_quota(session: &HarnessSession) -> RemainingUsageQuota {
    let runtime = get_session_runtime_usage_limits(session);
    remaining_runtime_usage_quota(&runtime, &committed_usage_amounts(session))
}

pub fn get_session_usage_limit_violation(
    session: &HarnessSession,
) -> Option<SessionUsageLimitViolation> {
    let runtime = get_session_runtime_usage_limits(session);
    find_runtime_usage_limit_violation(
        &configured_session_usage_limits(session.limits.as_ref()),
        &runtime,
        &committed_usage_amounts(session),
    )
}

/// Settled usage plus every live child reservation: what the session's limits must cover.
fn committed_usage_amounts(session: &HarnessSession) -> SessionUsageAmounts {
    let mut amounts = usage_amounts(&get_session_token_usage(session));
    for reservation in get_live_child_reservations(session).values() {
        let reserved = reservation.amounts;
        amounts.input_tokens += reserved.input_tokens.unwrap_or(0);
        amounts.output_tokens += reserved.output_tokens.unwrap_or(0);
        if let Some(cost) = reserved.cost_usd {
            amounts.cost_usd = Some(amounts.cost_usd.unwrap_or(0.0) + cost);
        }
    }
    amounts
}

/// The reservations whose agent handle is still live (starting, running, reserved or claimed). A
/// settled, parked, released or abandoned child holds nothing.
pub fn get_live_child_reservations(session: &HarnessSession) -> BTreeMap<String, ChildReservation> {
    let Some(mut reservations) =
        session
            .state_value(CHILD_RESERVATIONS_STATE_KEY)
            .and_then(|value| {
                serde_json::from_value::<BTreeMap<String, ChildReservation>>(value.clone()).ok()
            })
    else {
        return BTreeMap::new();
    };
    let live: Vec<String> = read_agent_handles(session.state.as_ref())
        .into_iter()
        .filter_map(|handle| match handle {
            AgentHandle::Starting { operation, .. } | AgentHandle::Running { operation, .. } => {
                Some(operation.id().to_string())
            }
            AgentHandle::Reserved { operation_id, .. }
            | AgentHandle::Claimed { operation_id, .. } => Some(operation_id),
            AgentHandle::Parked { .. } | AgentHandle::Available { .. } => None,
        })
        .collect();
    reservations.retain(|operation_id, _| live.contains(operation_id));
    reservations
}

/// Adds `amounts` to the live reservation of `operation_id`, pruning every reservation that is no
/// longer live. A top-up also marks the operation's single top-up as used and delivered.
pub fn reserve_child_allowance(
    session: &HarnessSession,
    operation_id: &str,
    amounts: &SessionRuntimeUsageLimits,
    kind: ChildReservationKind,
) -> HarnessSession {
    let mut reservations = get_live_child_reservations(session);
    let entry = reservations.entry(operation_id.to_string()).or_default();
    let add = |held: Option<u64>, more: Option<u64>| match (held, more) {
        (None, None) => None,
        (held, more) => Some(held.unwrap_or(0) + more.unwrap_or(0)),
    };
    entry.amounts = SessionRuntimeUsageLimits {
        cost_usd: match (entry.amounts.cost_usd, amounts.cost_usd) {
            (None, None) => None,
            (held, more) => Some(held.unwrap_or(0.0) + more.unwrap_or(0.0)),
        },
        input_tokens: add(entry.amounts.input_tokens, amounts.input_tokens),
        output_tokens: add(entry.amounts.output_tokens, amounts.output_tokens),
    };
    match kind {
        ChildReservationKind::Admission => {}
        ChildReservationKind::Resume => entry.undelivered = true,
        ChildReservationKind::Delivery => entry.undelivered = false,
        ChildReservationKind::TopUp => {
            entry.topped_up = true;
            entry.undelivered = false;
        }
    }
    write_child_reservations(session, reservations)
}

/// Drops the reservation of `operation_id`; settling the same operation twice is a no-op.
pub fn release_child_allowance(session: &HarnessSession, operation_id: &str) -> HarnessSession {
    let Some(value) = session.state_value(CHILD_RESERVATIONS_STATE_KEY) else {
        return session.clone();
    };
    let mut reservations: BTreeMap<String, ChildReservation> =
        serde_json::from_value(value.clone()).unwrap_or_default();
    if reservations.remove(operation_id).is_none() {
        return session.clone();
    }
    write_child_reservations(session, reservations)
}

fn write_child_reservations(
    session: &HarnessSession,
    reservations: BTreeMap<String, ChildReservation>,
) -> HarnessSession {
    if reservations.is_empty() {
        return session.without_state_entry(CHILD_RESERVATIONS_STATE_KEY);
    }
    session.with_state_entry(
        CHILD_RESERVATIONS_STATE_KEY,
        serde_json::to_value(reservations).expect("serializes"),
    )
}

/// Sets each capped runtime ceiling to the committed usage plus the owner's grant: a resumed
/// child spends only what its owner reserved for this invocation.
pub fn fund_session_runtime_usage_limits(
    session: &HarnessSession,
    grant: &SessionRuntimeUsageLimits,
) -> HarnessSession {
    let runtime = get_session_runtime_usage_limits(session);
    let used = committed_usage_amounts(session);
    let funded = SessionRuntimeUsageLimits {
        cost_usd: runtime
            .cost_usd
            .map(|_| used.cost_usd.unwrap_or(0.0) + grant.cost_usd.unwrap_or(0.0)),
        input_tokens: runtime
            .input_tokens
            .map(|_| used.input_tokens + grant.input_tokens.unwrap_or(0)),
        output_tokens: runtime
            .output_tokens
            .map(|_| used.output_tokens + grant.output_tokens.unwrap_or(0)),
    };
    session.with_state_entry(
        SESSION_RUNTIME_USAGE_LIMIT_KEY,
        serde_json::to_value(funded).expect("serializes"),
    )
}

/// Raises each capped runtime ceiling by the owner's top-up grant.
pub fn raise_session_runtime_usage_limits(
    session: &HarnessSession,
    grant: &SessionRuntimeUsageLimits,
) -> HarnessSession {
    let runtime = get_session_runtime_usage_limits(session);
    let raised = SessionRuntimeUsageLimits {
        cost_usd: runtime
            .cost_usd
            .map(|limit| limit + grant.cost_usd.unwrap_or(0.0)),
        input_tokens: runtime
            .input_tokens
            .map(|limit| limit + grant.input_tokens.unwrap_or(0)),
        output_tokens: runtime
            .output_tokens
            .map(|limit| limit + grant.output_tokens.unwrap_or(0)),
    };
    session.with_state_entry(
        SESSION_RUNTIME_USAGE_LIMIT_KEY,
        serde_json::to_value(raised).expect("serializes"),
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

/// Marks only this maintenance contribution reported, preserving earlier unreported caller usage.
pub fn mark_session_usage_reported(
    session: &HarnessSession,
    usage: &TokenUsageDelta,
) -> HarnessSession {
    let reported: TokenUsageTotals = session
        .state_value(REPORTED_SESSION_USAGE_STATE_KEY)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default();
    let next = add_token_usage(&reported, &to_token_usage_delta(Some(usage)));
    session.with_state_entry(
        REPORTED_SESSION_USAGE_STATE_KEY,
        serde_json::to_value(next).expect("serializes"),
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
        usage_window: previous.and_then(|state| state.usage_window.clone()),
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

    #[test]
    fn approved_window_preserves_raw_reporting_and_all_accumulation_paths() {
        let base = TurnUsageState {
            session: TokenUsageTotals {
                input_tokens: 10,
                ..Default::default()
            },
            ..Default::default()
        };
        let session = set_turn_usage_state(&HarnessSession::default(), &base).with_state_entry(
            REPORTED_SESSION_USAGE_STATE_KEY,
            serde_json::to_value(TokenUsageTotals {
                input_tokens: 3,
                ..Default::default()
            })
            .unwrap(),
        );
        let window = approved_session_usage_window(session.state.as_ref()).unwrap();
        assert_eq!(window.index, 1);
        let approved = set_session_usage_window(&session, window.clone()).unwrap();
        assert_eq!(get_session_token_usage(&approved), base.session);
        assert_eq!(
            approved.state_value(REPORTED_SESSION_USAGE_STATE_KEY),
            session.state_value(REPORTED_SESSION_USAGE_STATE_KEY)
        );
        let prior = try_get_turn_usage_state(approved.state.as_ref()).unwrap();
        let own = accumulate_turn_usage(
            Some(&prior),
            "next-turn",
            Some(&TokenUsageDelta {
                input_tokens: Some(3),
                ..Default::default()
            }),
        );
        let delegated = accumulate_session_usage(
            Some(&own),
            &TokenUsageDelta {
                input_tokens: Some(4),
                ..Default::default()
            },
        );
        assert_eq!(delegated.session.input_tokens, 17);
        assert_eq!(delegated.usage_window, Some(window));
        assert_eq!(delegated.turn.input_tokens, 3);
    }

    #[test]
    fn malformed_or_decreasing_approved_windows_are_not_empty_usage() {
        let base = TurnUsageState {
            session: TokenUsageTotals {
                input_tokens: 10,
                ..Default::default()
            },
            ..Default::default()
        };
        let session = set_turn_usage_state(&HarnessSession::default(), &base);
        let invalid = SessionUsageWindow {
            start: TokenUsageTotals {
                input_tokens: 11,
                ..Default::default()
            },
            index: 1,
        };
        assert!(set_session_usage_window(&session, invalid).is_err());
        let value = serde_json::to_value(TurnUsageState {
            usage_window: Some(SessionUsageWindow {
                start: base.session,
                index: u64::MAX,
            }),
            ..base
        })
        .unwrap();
        let session = session.with_state_entry(HARNESS_TURN_USAGE_STATE_KEY, value);
        assert!(approved_session_usage_window(session.state.as_ref()).is_err());
    }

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
            usage_window: None,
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
                    usage_window: None,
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
                    usage_window: None,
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
                    usage_window: None,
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
                usage_window: None,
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
                    usage_window: None,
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
                    usage_window: None,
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
                usage_window: None,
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

    mod child_reservations {
        use super::*;
        use crate::handles::store::{AgentAddress, AgentIdentity, write_handles};

        fn claimed(operation_id: &str) -> AgentHandle {
            AgentHandle::Claimed {
                identity: AgentIdentity {
                    id: format!("ag_{operation_id}"),
                    name: "writer".into(),
                    node_id: "node".into(),
                },
                operation_id: operation_id.into(),
                call_id: Some(operation_id.into()),
                address: AgentAddress::Local {
                    session_id: format!("child-{operation_id}"),
                    continuation_token: format!("subagent:{operation_id}"),
                },
                owner_id: "run".into(),
            }
        }

        fn input(tokens: u64) -> SessionRuntimeUsageLimits {
            SessionRuntimeUsageLimits {
                input_tokens: Some(tokens),
                ..Default::default()
            }
        }

        #[test]
        fn live_reservations_count_against_the_limit_until_released() {
            let session = HarnessSession {
                limits: Some(SessionLimits {
                    max_input_tokens_per_session: Some(100),
                    ..Default::default()
                }),
                ..make_session(None)
            };
            let session = write_handles(&session, vec![claimed("op-a"), claimed("op-b")]).unwrap();
            let session = reserve_child_allowance(
                &session,
                "op-a",
                &input(50),
                ChildReservationKind::Admission,
            );
            let session = reserve_child_allowance(
                &session,
                "op-b",
                &input(25),
                ChildReservationKind::Admission,
            );
            let session =
                reserve_child_allowance(&session, "op-a", &input(25), ChildReservationKind::TopUp);
            assert!(get_session_usage_limit_violation(&session).is_some());
            assert_eq!(
                get_session_remaining_usage_quota(&session).input_tokens,
                Some(0)
            );
            assert!(get_live_child_reservations(&session)["op-a"].topped_up);

            // A child whose handle is no longer live holds nothing, even before its release.
            let parked = write_handles(&session, vec![claimed("op-a")]).unwrap();
            assert_eq!(
                get_session_remaining_usage_quota(&parked).input_tokens,
                Some(25)
            );

            // Releasing twice is the same as releasing once.
            let released = release_child_allowance(&session, "op-a");
            assert_eq!(release_child_allowance(&released, "op-a"), released);
            assert_eq!(
                get_session_remaining_usage_quota(&released).input_tokens,
                Some(75)
            );
        }

        #[test]
        fn a_top_up_raises_every_capped_ceiling_by_its_grant() {
            let session = HarnessSession {
                limits: Some(SessionLimits {
                    max_input_tokens_per_session: Some(50),
                    ..Default::default()
                }),
                ..make_session(None)
            };
            let raised = raise_session_runtime_usage_limits(&session, &input(50));
            assert_eq!(
                get_session_runtime_usage_limits(&raised),
                SessionRuntimeUsageLimits {
                    input_tokens: Some(100),
                    ..Default::default()
                }
            );
        }
    }
}
