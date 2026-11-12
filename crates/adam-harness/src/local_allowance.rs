//! Local child allowance ownership, separate from actual provider usage.

use std::collections::BTreeMap;

use adam_protocol::{Limit, LocalAllowanceCheckpoint, LocalInvocationAllowance, RunSessionLimits};
use serde::{Deserialize, Serialize};

use crate::error::{HarnessError, HarnessResult};
use crate::session_usage_limits::{RemainingUsageQuota, SessionRuntimeUsageLimits};
use crate::turn_tag_state::{
    TokenUsageTotals, get_session_runtime_usage_limits, get_session_token_usage,
};
use crate::types::{HarnessSession, SessionStateMap, state_entry};

pub const PARENT_ALLOWANCES_KEY: &str = "eve.harness.localAllowances";
pub const CHILD_ALLOWANCE_KEY: &str = "eve.harness.localAllowance";
pub const RESERVATION_WAIT_KEY: &str = "eve.harness.localAllowanceWait";

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AllowanceAmounts {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
}

impl AllowanceAmounts {
    pub const fn zero() -> Self {
        Self {
            input_tokens: Some(0),
            output_tokens: Some(0),
            cost_usd: Some(0.0),
        }
    }

    pub fn subtracting_held(self, held: Self) -> Self {
        Self {
            input_tokens: self
                .input_tokens
                .map(|amount| amount.saturating_sub(held.input_tokens.unwrap_or(0))),
            output_tokens: self
                .output_tokens
                .map(|amount| amount.saturating_sub(held.output_tokens.unwrap_or(0))),
            cost_usd: self
                .cost_usd
                .map(|amount| (amount - held.cost_usd.unwrap_or(0.0)).max(0.0)),
        }
    }

    pub fn adding_held(self, held: Self) -> HarnessResult<Self> {
        fn add(left: Option<u64>, held: Option<u64>) -> HarnessResult<Option<u64>> {
            left.map(|left| {
                left.checked_add(held.unwrap_or(0))
                    .ok_or_else(|| HarnessError::message("Local allowance total overflow."))
            })
            .transpose()
        }
        let total = Self {
            input_tokens: add(self.input_tokens, held.input_tokens)?,
            output_tokens: add(self.output_tokens, held.output_tokens)?,
            cost_usd: self
                .cost_usd
                .map(|amount| amount + held.cost_usd.unwrap_or(0.0)),
        };
        total.validate()?;
        Ok(total)
    }

    pub fn from_limits(limits: &RunSessionLimits) -> Self {
        Self {
            input_tokens: limits
                .max_input_tokens_per_session
                .and_then(|limit| limit.value()),
            output_tokens: limits
                .max_output_tokens_per_session
                .and_then(|limit| limit.value()),
            cost_usd: limits
                .max_token_cost_usd_per_session
                .and_then(|limit| limit.value()),
        }
    }

    pub fn limits(self) -> RunSessionLimits {
        RunSessionLimits {
            max_input_tokens_per_session: Some(
                self.input_tokens
                    .map_or(Limit::Off(adam_protocol::False), Limit::Value),
            ),
            max_output_tokens_per_session: Some(
                self.output_tokens
                    .map_or(Limit::Off(adam_protocol::False), Limit::Value),
            ),
            max_token_cost_usd_per_session: self.cost_usd.map(Limit::Value),
        }
    }

    pub fn remaining(self, used: &TokenUsageTotals) -> Self {
        Self {
            input_tokens: self
                .input_tokens
                .map(|amount| amount.saturating_sub(used.input_tokens)),
            output_tokens: self
                .output_tokens
                .map(|amount| amount.saturating_sub(used.output_tokens)),
            cost_usd: self
                .cost_usd
                .map(|amount| (amount - used.cost_usd).max(0.0)),
        }
    }

    pub fn split(self, count: u64) -> Self {
        let count = count.max(1);
        Self {
            input_tokens: self.input_tokens.map(|amount| amount / count),
            output_tokens: self.output_tokens.map(|amount| amount / count),
            cost_usd: self.cost_usd.map(|amount| amount / count as f64),
        }
    }

    pub fn tighter(self, authored: Self) -> Self {
        fn minimum<T: PartialOrd + Copy>(left: Option<T>, right: Option<T>) -> Option<T> {
            match (left, right) {
                (Some(left), Some(right)) => Some(if left < right { left } else { right }),
                (left, right) => left.or(right),
            }
        }
        Self {
            input_tokens: minimum(self.input_tokens, authored.input_tokens),
            output_tokens: minimum(self.output_tokens, authored.output_tokens),
            cost_usd: minimum(self.cost_usd, authored.cost_usd),
        }
    }

    pub fn exhausted(self) -> bool {
        self.input_tokens == Some(0)
            || self.output_tokens == Some(0)
            || self.cost_usd.is_some_and(|amount| amount <= 0.0)
    }

    fn validate(self) -> HarnessResult<()> {
        if self
            .cost_usd
            .is_some_and(|amount| !amount.is_finite() || amount < 0.0)
        {
            return Err(HarnessError::message("Invalid local allowance token cost."));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase"
)]
pub enum AllowanceBinding {
    Granted {
        allowance: LocalInvocationAllowance,
    },
    Planned {
        identity: adam_protocol::LocalInvocationIdentity,
    },
    Legacy {
        parent_session_id: String,
        child_session_id: Option<String>,
        operation_id: String,
        owner_id: String,
        call_id: String,
    },
}

impl AllowanceBinding {
    pub fn operation_id(&self) -> &str {
        match self {
            Self::Granted { allowance } => &allowance.identity.operation_id,
            Self::Planned { identity, .. } => &identity.operation_id,
            Self::Legacy { operation_id, .. } => operation_id,
        }
    }
    pub fn parent_id(&self) -> &str {
        match self {
            Self::Granted { allowance } => &allowance.identity.parent_session_id,
            Self::Planned { identity, .. } => &identity.parent_session_id,
            Self::Legacy {
                parent_session_id, ..
            } => parent_session_id,
        }
    }
    pub fn child_id(&self) -> Option<&str> {
        match self {
            Self::Granted { allowance } => Some(&allowance.identity.child_session_id),
            Self::Planned { identity, .. } => Some(&identity.child_session_id),
            Self::Legacy {
                child_session_id, ..
            } => child_session_id.as_deref(),
        }
    }
    pub fn owner_id(&self) -> &str {
        match self {
            Self::Granted { allowance } => &allowance.identity.owner_id,
            Self::Planned { identity, .. } => &identity.owner_id,
            Self::Legacy { owner_id, .. } => owner_id,
        }
    }
    pub fn call_id(&self) -> &str {
        match self {
            Self::Granted { allowance } => &allowance.identity.call_id,
            Self::Planned { identity, .. } => &identity.call_id,
            Self::Legacy { call_id, .. } => call_id,
        }
    }
    pub fn grant(&self) -> Option<&LocalInvocationAllowance> {
        match self {
            Self::Granted { allowance } => Some(allowance),
            Self::Planned { .. } | Self::Legacy { .. } => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParentAllowance {
    pub binding: AllowanceBinding,
    pub outstanding: AllowanceAmounts,
    pub closed: bool,
    pub unknown: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParentAllowances {
    pub invocations: BTreeMap<String, ParentAllowance>,
    pub accounted_children: BTreeMap<String, TokenUsageTotals>,
    pub checkpoints: BTreeMap<String, u64>,
    pub pending: BTreeMap<String, LocalAllowanceCheckpoint>,
    pub cohort_shares: BTreeMap<String, AllowanceAmounts>,
    pub next_generation: u64,
}

pub fn read_parent_allowances(
    state: Option<&SessionStateMap>,
) -> HarnessResult<Option<ParentAllowances>> {
    let Some(value) = state_entry(state, PARENT_ALLOWANCES_KEY) else {
        return Ok(None);
    };
    let ledger: ParentAllowances = serde_json::from_value(value.clone()).map_err(|error| {
        HarnessError::message(format!("Invalid local allowance ledger: {error}"))
    })?;
    for (id, entry) in &ledger.invocations {
        if id != entry.binding.operation_id() {
            return Err(HarnessError::message(
                "Local allowance operation identity mismatch.",
            ));
        }
        entry.outstanding.validate()?;
        if let Some(allowance) = entry.binding.grant() {
            AllowanceAmounts::from_limits(&allowance.limits).validate()?;
        }
    }
    Ok(Some(ledger))
}

pub fn write_parent_allowances(
    session: &HarnessSession,
    ledger: &ParentAllowances,
) -> HarnessResult<HarnessSession> {
    let value =
        serde_json::to_value(ledger).map_err(|error| HarnessError::message(error.to_string()))?;
    let next = session.with_state_entry(PARENT_ALLOWANCES_KEY, value);
    read_parent_allowances(next.state.as_ref())?;
    Ok(next)
}

pub fn unreserved_quota(session: &HarnessSession) -> HarnessResult<AllowanceAmounts> {
    let limits = effective_runtime_limits(session)?;
    let usage = get_session_token_usage(session);
    let mut free = AllowanceAmounts {
        input_tokens: limits
            .input_tokens
            .map(|limit| limit.saturating_sub(usage.input_tokens)),
        output_tokens: limits
            .output_tokens
            .map(|limit| limit.saturating_sub(usage.output_tokens)),
        cost_usd: limits
            .cost_usd
            .map(|limit| (limit - usage.cost_usd).max(0.0)),
    };
    if let Some(ledger) = read_parent_allowances(session.state.as_ref())? {
        for entry in ledger.invocations.values() {
            if entry.unknown {
                free.input_tokens = free.input_tokens.map(|_| 0);
                free.output_tokens = free.output_tokens.map(|_| 0);
                free.cost_usd = free.cost_usd.map(|_| 0.0);
                continue;
            }
            free.input_tokens = free
                .input_tokens
                .map(|amount| amount.saturating_sub(entry.outstanding.input_tokens.unwrap_or(0)));
            free.output_tokens = free
                .output_tokens
                .map(|amount| amount.saturating_sub(entry.outstanding.output_tokens.unwrap_or(0)));
            free.cost_usd = free
                .cost_usd
                .map(|amount| (amount - entry.outstanding.cost_usd.unwrap_or(0.0)).max(0.0));
        }
    }
    Ok(free)
}

pub fn has_outstanding_allowances(session: &HarnessSession) -> HarnessResult<bool> {
    Ok(
        read_parent_allowances(session.state.as_ref())?.is_some_and(|ledger| {
            ledger.invocations.values().any(|entry| {
                entry.unknown
                    || entry
                        .outstanding
                        .input_tokens
                        .is_some_and(|amount| amount > 0)
                    || entry
                        .outstanding
                        .output_tokens
                        .is_some_and(|amount| amount > 0)
                    || entry
                        .outstanding
                        .cost_usd
                        .is_some_and(|amount| amount > 0.0)
            })
        }),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ChildAllowancePhase {
    Active,
    AwaitingGrant,
    Closed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChildAllowance {
    pub parent_session_id: String,
    pub operation_id: String,
    pub allowance: Option<LocalInvocationAllowance>,
    pub phase: ChildAllowancePhase,
    pub baseline: TokenUsageTotals,
    pub checkpoint: LocalAllowanceCheckpoint,
    pub checkpoint_usage: TokenUsageTotals,
    pub nested_outstanding: AllowanceAmounts,
    pub nested_unknown: bool,
    pub checkpoint_notification: bool,
    pub resume_requested: bool,
}

pub fn read_child_allowance(
    state: Option<&SessionStateMap>,
) -> HarnessResult<Option<ChildAllowance>> {
    state_entry(state, CHILD_ALLOWANCE_KEY)
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|error| HarnessError::message(format!("Invalid child allowance: {error}")))
        })
        .transpose()
}

pub fn write_child_allowance(
    session: &HarnessSession,
    allowance: &ChildAllowance,
) -> HarnessResult<HarnessSession> {
    Ok(session.with_state_entry(
        CHILD_ALLOWANCE_KEY,
        serde_json::to_value(allowance)
            .map_err(|error| HarnessError::message(error.to_string()))?,
    ))
}

pub fn child_allowance_ceiling(
    session: &HarnessSession,
) -> HarnessResult<Option<SessionRuntimeUsageLimits>> {
    let Some(child) = read_child_allowance(session.state.as_ref())? else {
        return Ok(None);
    };
    if child.phase != ChildAllowancePhase::Active {
        return Ok(Some(SessionRuntimeUsageLimits {
            input_tokens: Some(0),
            output_tokens: Some(0),
            cost_usd: Some(0.0),
        }));
    }
    let allowance = child
        .allowance
        .as_ref()
        .ok_or_else(|| HarnessError::message("Active child has no owner allowance."))?;
    let amounts = AllowanceAmounts::from_limits(&allowance.limits);
    Ok(Some(SessionRuntimeUsageLimits {
        input_tokens: amounts
            .input_tokens
            .map(|amount| child.baseline.input_tokens.saturating_add(amount)),
        output_tokens: amounts
            .output_tokens
            .map(|amount| child.baseline.output_tokens.saturating_add(amount)),
        cost_usd: amounts
            .cost_usd
            .map(|amount| child.baseline.cost_usd + amount),
    }))
}

pub fn nested_obligations(session: &HarnessSession) -> HarnessResult<(AllowanceAmounts, bool)> {
    let mut total = AllowanceAmounts {
        input_tokens: Some(0),
        output_tokens: Some(0),
        cost_usd: Some(0.0),
    };
    let mut unknown = false;
    if let Some(ledger) = read_parent_allowances(session.state.as_ref())? {
        for entry in ledger.invocations.values() {
            unknown |= entry.unknown;
            total.input_tokens = Some(
                total
                    .input_tokens
                    .unwrap_or(0)
                    .saturating_add(entry.outstanding.input_tokens.unwrap_or(0)),
            );
            total.output_tokens = Some(
                total
                    .output_tokens
                    .unwrap_or(0)
                    .saturating_add(entry.outstanding.output_tokens.unwrap_or(0)),
            );
            total.cost_usd =
                Some(total.cost_usd.unwrap_or(0.0) + entry.outstanding.cost_usd.unwrap_or(0.0));
        }
    }
    Ok((total, unknown))
}

pub fn quota_from_amounts(amounts: AllowanceAmounts) -> RemainingUsageQuota {
    RemainingUsageQuota {
        input_tokens: amounts.input_tokens,
        output_tokens: amounts.output_tokens,
        cost_usd: amounts.cost_usd,
    }
}

pub fn effective_runtime_limits(
    session: &HarnessSession,
) -> HarnessResult<SessionRuntimeUsageLimits> {
    let authored = get_session_runtime_usage_limits(session);
    let Some(child) = child_allowance_ceiling(session)? else {
        return Ok(authored);
    };
    let amounts = AllowanceAmounts {
        input_tokens: authored.input_tokens,
        output_tokens: authored.output_tokens,
        cost_usd: authored.cost_usd,
    }
    .tighter(AllowanceAmounts {
        input_tokens: child.input_tokens,
        output_tokens: child.output_tokens,
        cost_usd: child.cost_usd,
    });
    Ok(SessionRuntimeUsageLimits {
        input_tokens: amounts.input_tokens,
        output_tokens: amounts.output_tokens,
        cost_usd: amounts.cost_usd,
    })
}

pub fn pause_child_for_allowance(
    session: &HarnessSession,
    resume: bool,
) -> HarnessResult<HarnessSession> {
    let mut child = read_child_allowance(session.state.as_ref())?.ok_or_else(|| {
        HarnessError::message("A delegated allowance pause requires its child binding.")
    })?;
    child.phase = ChildAllowancePhase::AwaitingGrant;
    child.checkpoint.sequence =
        child.checkpoint.sequence.checked_add(1).ok_or_else(|| {
            HarnessError::message("Local allowance checkpoint sequence exhausted.")
        })?;
    child.checkpoint_usage = get_session_token_usage(session);
    (child.nested_outstanding, child.nested_unknown) = nested_obligations(session)?;
    child.checkpoint_notification = true;
    child.resume_requested = resume;
    write_child_allowance(session, &child)
}

pub fn close_child_allowance(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let Some(mut child) = read_child_allowance(session.state.as_ref())? else {
        return Ok(session.clone());
    };
    let usage = get_session_token_usage(session);
    let (nested, unknown) = nested_obligations(session)?;
    if child.phase == ChildAllowancePhase::Closed
        && child.checkpoint_usage == usage
        && child.nested_outstanding == nested
        && child.nested_unknown == unknown
    {
        return Ok(session.clone());
    }
    child.phase = ChildAllowancePhase::Closed;
    child.checkpoint.sequence =
        child.checkpoint.sequence.checked_add(1).ok_or_else(|| {
            HarnessError::message("Local allowance checkpoint sequence exhausted.")
        })?;
    child.checkpoint_usage = usage;
    child.nested_outstanding = nested;
    child.nested_unknown = unknown;
    child.checkpoint_notification = false;
    child.resume_requested = false;
    write_child_allowance(session, &child)
}

pub fn activate_child_allowance(
    session: &HarnessSession,
    allowance: &LocalInvocationAllowance,
) -> HarnessResult<HarnessSession> {
    if allowance.identity.child_session_id != session.session_id {
        return Err(HarnessError::message(
            "Local allowance targets another child session.",
        ));
    }
    let previous = read_child_allowance(session.state.as_ref())?;
    if let Some(previous) = &previous {
        if previous.parent_session_id != allowance.identity.parent_session_id {
            return Err(HarnessError::message(
                "Local allowance cannot change the immutable parent.",
            ));
        }
        if let Some(active) = &previous.allowance {
            if allowance.generation < active.generation {
                return Err(HarnessError::message("Stale local allowance generation."));
            }
            if allowance.generation == active.generation {
                return if active == allowance && previous.phase == ChildAllowancePhase::Active {
                    Ok(session.clone())
                } else {
                    Err(HarnessError::message(
                        "An old allowance cannot reopen a closed invocation.",
                    ))
                };
            }
            if previous.phase == ChildAllowancePhase::Active {
                return Err(HarnessError::message(
                    "An active local allowance must checkpoint before replacement.",
                ));
            }
        }
    }
    let baseline = get_session_token_usage(session);
    let child = ChildAllowance {
        parent_session_id: allowance.identity.parent_session_id.clone(),
        operation_id: allowance.identity.operation_id.clone(),
        allowance: Some(allowance.clone()),
        phase: ChildAllowancePhase::Active,
        baseline,
        checkpoint: LocalAllowanceCheckpoint {
            parent_session_id: allowance.identity.parent_session_id.clone(),
            child_session_id: session.session_id.clone(),
            operation_id: allowance.identity.operation_id.clone(),
            sequence: previous
                .as_ref()
                .map_or(0, |state| state.checkpoint.sequence),
        },
        checkpoint_usage: baseline,
        nested_outstanding: AllowanceAmounts::default(),
        nested_unknown: false,
        checkpoint_notification: false,
        resume_requested: false,
    };
    write_child_allowance(session, &child)
}

pub fn reserve_local_allowance(
    session: &HarnessSession,
    allowance: LocalInvocationAllowance,
) -> HarnessResult<HarnessSession> {
    if allowance.identity.parent_session_id != session.session_id {
        return Err(HarnessError::message(
            "A local allowance must belong to this parent session.",
        ));
    }
    if allowance.generation == 0 {
        return Err(HarnessError::message(
            "An issued local allowance requires a positive generation.",
        ));
    }
    let mut ledger = read_parent_allowances(session.state.as_ref())?.unwrap_or_default();
    if let Some(existing) = ledger.invocations.get(&allowance.identity.operation_id) {
        if !existing.closed {
            if let AllowanceBinding::Planned { identity } = &existing.binding {
                if identity != &allowance.identity {
                    return Err(HarnessError::message(
                        "A local grant cannot change its planned invocation identity.",
                    ));
                }
            } else {
                return if existing.binding.grant() == Some(&allowance) {
                    Ok(session.clone())
                } else {
                    Err(HarnessError::message(
                        "Conflicting active local invocation.",
                    ))
                };
            }
        }
        if existing.binding.parent_id() != allowance.identity.parent_session_id
            || existing.binding.child_id() != Some(allowance.identity.child_session_id.as_str())
            || existing.binding.owner_id() != allowance.identity.owner_id
            || existing.binding.call_id() != allowance.identity.call_id
            || existing.binding.grant().is_some_and(|old| {
                allowance.generation <= old.generation
                    || allowance.identity.node_id != old.identity.node_id
                    || allowance.identity.request_fingerprint != old.identity.request_fingerprint
            })
        {
            return Err(HarnessError::message(
                "A local regrant cannot change its invocation binding or reuse a closed generation.",
            ));
        }
    }
    let requested = AllowanceAmounts::from_limits(&allowance.limits);
    requested.validate()?;
    let (held, unknown) = held_for_child(&ledger, &allowance.identity.child_session_id)?;
    let planned = ledger
        .invocations
        .get(&allowance.identity.operation_id)
        .filter(|entry| matches!(&entry.binding, AllowanceBinding::Planned { .. }))
        .map(|entry| entry.outstanding);
    let available = unreserved_quota(session)?
        .adding_held(held)?
        .adding_held(planned.unwrap_or_else(AllowanceAmounts::zero))?;
    if let Some(planned) = planned
        && requested.tighter(planned.adding_held(held)?) != requested
    {
        return Err(HarnessError::message(
            "A known local cohort grant cannot exceed its reserved share.",
        ));
    }
    if requested.tighter(available) != requested
        || held.tighter(requested) != held
        || (unknown
            && (available.input_tokens.is_some()
                || available.output_tokens.is_some()
                || available.cost_usd.is_some()))
    {
        return Err(HarnessError::message(
            "Local allowance exceeds verified unreserved parent quota or discards a retained obligation.",
        ));
    }
    for entry in ledger.invocations.values_mut().filter(|entry| {
        entry.binding.child_id() == Some(allowance.identity.child_session_id.as_str())
    }) {
        let planned = matches!(&entry.binding, AllowanceBinding::Planned { .. });
        if planned && entry.binding.operation_id() != allowance.identity.operation_id {
            continue;
        }
        if !entry.closed && !planned {
            return Err(HarnessError::message(
                "An existing local invocation must checkpoint before a new grant.",
            ));
        }
        entry.outstanding = AllowanceAmounts::zero();
        entry.unknown = false;
    }
    ledger.pending.remove(&allowance.identity.child_session_id);
    ledger.next_generation = ledger.next_generation.max(allowance.generation);
    ledger.invocations.insert(
        allowance.identity.operation_id.clone(),
        ParentAllowance {
            binding: AllowanceBinding::Granted { allowance },
            outstanding: requested,
            closed: false,
            unknown,
        },
    );
    write_parent_allowances(session, &ledger)
}

pub fn held_for_child(
    ledger: &ParentAllowances,
    child_id: &str,
) -> HarnessResult<(AllowanceAmounts, bool)> {
    let mut held = AllowanceAmounts::zero();
    let mut unknown = false;
    for entry in ledger
        .invocations
        .values()
        .filter(|entry| entry.closed && entry.binding.child_id() == Some(child_id))
    {
        held = held.adding_held(entry.outstanding)?;
        unknown |= entry.unknown;
    }
    Ok((held, unknown))
}

pub fn record_local_checkpoint(
    session: &HarnessSession,
    checkpoint: &LocalAllowanceCheckpoint,
    totals: &TokenUsageTotals,
    retained: AllowanceAmounts,
    unknown: bool,
) -> HarnessResult<HarnessSession> {
    let mut ledger = read_parent_allowances(session.state.as_ref())?
        .ok_or_else(|| HarnessError::message("Child checkpoint has no parent allowance record."))?;
    let entry = ledger
        .invocations
        .get(&checkpoint.operation_id)
        .ok_or_else(|| HarnessError::message("Child checkpoint names an unknown invocation."))?;
    if entry.binding.child_id() != Some(checkpoint.child_session_id.as_str())
        || entry.binding.parent_id() != checkpoint.parent_session_id
        || checkpoint.parent_session_id != session.session_id
    {
        return Err(HarnessError::message(
            "Child checkpoint binding does not match its parent allowance.",
        ));
    }
    if ledger
        .checkpoints
        .get(&checkpoint.child_session_id)
        .is_some_and(|sequence| *sequence >= checkpoint.sequence)
    {
        return Ok(session.clone());
    }
    let previous = ledger
        .accounted_children
        .get(&checkpoint.child_session_id)
        .copied()
        .unwrap_or_default();
    if totals.input_tokens < previous.input_tokens
        || totals.output_tokens < previous.output_tokens
        || totals.cache_read_tokens < previous.cache_read_tokens
        || totals.cache_write_tokens < previous.cache_write_tokens
        || totals.cost_usd < previous.cost_usd
    {
        return Err(HarnessError::message(
            "Committed child usage cannot move backward.",
        ));
    }
    let delta = crate::turn_tag_state::TokenUsageDelta {
        input_tokens: Some(totals.input_tokens - previous.input_tokens),
        output_tokens: Some(totals.output_tokens - previous.output_tokens),
        cache_read_tokens: Some(totals.cache_read_tokens - previous.cache_read_tokens),
        cache_write_tokens: Some(totals.cache_write_tokens - previous.cache_write_tokens),
        cost_usd: totals
            .saw_cost
            .then_some(totals.cost_usd - previous.cost_usd),
    };
    let usage = crate::turn_tag_state::accumulate_session_usage(
        crate::turn_tag_state::get_turn_usage_state(session.state.as_ref()).as_ref(),
        &delta,
    );
    for entry in ledger.invocations.values_mut().filter(|entry| {
        entry.binding.child_id() == Some(checkpoint.child_session_id.as_str())
            && !matches!(&entry.binding, AllowanceBinding::Planned { .. })
    }) {
        entry.closed = true;
        entry.outstanding = AllowanceAmounts {
            input_tokens: Some(0),
            output_tokens: Some(0),
            cost_usd: Some(0.0),
        };
        entry.unknown = false;
    }
    let entry = ledger
        .invocations
        .get_mut(&checkpoint.operation_id)
        .expect("validated above");
    entry.outstanding = retained;
    entry.unknown = unknown;
    ledger
        .accounted_children
        .insert(checkpoint.child_session_id.clone(), *totals);
    ledger
        .checkpoints
        .insert(checkpoint.child_session_id.clone(), checkpoint.sequence);
    write_parent_allowances(
        &crate::turn_tag_state::set_turn_usage_state(session, &usage),
        &ledger,
    )
}
