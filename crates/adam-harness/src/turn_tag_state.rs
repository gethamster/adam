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
