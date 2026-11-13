//! Token budget a delegated child inherits from its parent (`subagents/token-budget.ts`).

use std::collections::BTreeMap;

use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::{AgentAddress, AgentHandle};
use adam_harness::session_usage_limits::SessionRuntimeUsageLimits;
use adam_harness::turn_tag_state::{
    ChildReservationKind, get_live_child_reservations, get_session_remaining_usage_quota,
    reserve_child_allowance,
};
use adam_harness::types::HarnessSession;
use adam_protocol::{Limit, RunSessionLimits};
use adam_tasks::workflow_tool_runs::{
    WorkflowToolRun, get_workflow_tool_runs, read_workflow_task_view,
};

/// Computes the session token limits a delegated child inherits from its parent: the parent's
/// unreserved remaining runtime-limit quota divided by `fanout_size`, per axis. [`Limit::Off`]
/// marks an axis with no inherited cap.
///
/// An owner admitting a workflow `agent()` call divides by [`local_allowance_fanout`], so
/// concurrent children and the parent's held-back share are collectively bounded by the
/// remainder. Settled children's usage and live children's reservations are already out of the
/// remainder. A granted continuation bumps the parent's runtime limit, so children admitted after
/// a grant draw from the fresh window.
pub fn resolve_remaining_session_token_limits(
    session: &HarnessSession,
    fanout_size: u32,
) -> RunSessionLimits {
    let normalized_fanout_size = fanout_size.max(1);
    let remaining = get_session_remaining_usage_quota(session);
    RunSessionLimits {
        max_input_tokens_per_session: Some(grant_token_share(
            remaining.input_tokens,
            normalized_fanout_size,
        )),
        max_output_tokens_per_session: Some(grant_token_share(
            remaining.output_tokens,
            normalized_fanout_size,
        )),
        max_token_cost_usd_per_session: remaining
            .cost_usd
            .map(|cost| Limit::Value(cost / f64::from(normalized_fanout_size))),
    }
}

fn grant_token_share(remaining: Option<u64>, fan_out: u32) -> Limit<u64> {
    match remaining {
        None => Limit::Off(adam_protocol::False),
        Some(remaining) => Limit::Value(remaining / u64::from(fan_out)),
    }
}

/// Whether the parent caps any axis. Without one, every share is uncapped whatever the divisor.
pub fn has_capped_axis(session: &HarnessSession) -> bool {
    let remaining = get_session_remaining_usage_quota(session);
    remaining.input_tokens.is_some()
        || remaining.output_tokens.is_some()
        || remaining.cost_usd.is_some()
}

/// The divisor of an owner-scoped local invocation's allowance: every workflow-tool run other
/// than `owner_id` that holds no live child yet (its first `agent()` call may still arrive),
/// `in_flight` calls the same run already sent that the owner has not admitted yet, the
/// invocation itself, and one share the parent holds back. Admission and the top-up use the same
/// divisor, for blocking and background owners alike.
pub fn local_allowance_fanout(session: &HarnessSession, owner_id: &str, in_flight: usize) -> u32 {
    let live_owners: Vec<String> = read_agent_handles(session.state.as_ref())
        .into_iter()
        .filter_map(|handle| match handle {
            AgentHandle::Reserved { owner_id, .. } | AgentHandle::Claimed { owner_id, .. } => {
                Some(owner_id)
            }
            _ => None,
        })
        .collect();
    let unadmitted = get_workflow_tool_runs(session.state.as_ref())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|run| match run {
            WorkflowToolRun::Blocking(run) => Some(run.address.run_id),
            WorkflowToolRun::Background(run) => read_workflow_task_view(&run.task)
                .is_ok_and(|view| view.is_none())
                .then_some(run.task.task_id),
        })
        .filter(|owner| owner != owner_id && !live_owners.contains(owner))
        .count();
    u32::try_from(unadmitted + in_flight)
        .unwrap_or(u32::MAX)
        .saturating_add(2)
}

/// The reservable amounts of a child's limits, or `None` when a capped axis grants nothing.
pub fn allowance_amounts(limits: &RunSessionLimits) -> Option<SessionRuntimeUsageLimits> {
    let amounts = SessionRuntimeUsageLimits {
        cost_usd: limits
            .max_token_cost_usd_per_session
            .as_ref()
            .and_then(Limit::value),
        input_tokens: limits
            .max_input_tokens_per_session
            .as_ref()
            .and_then(Limit::value),
        output_tokens: limits
            .max_output_tokens_per_session
            .as_ref()
            .and_then(Limit::value),
    };
    let exhausted = amounts.input_tokens == Some(0)
        || amounts.output_tokens == Some(0)
        || amounts.cost_usd.is_some_and(|cost| cost <= 0.0);
    (!exhausted).then_some(amounts)
}

/// Parent session-state key: every call the owner funded, by operation id. Unlike the claimed
/// handle, a record outlives the owner releasing the handle when the call's run ends.
const FUNDED_CALLS_STATE_KEY: &str = "eve.harness.fundedCalls";

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct FundedCall {
    call_id: String,
    child_session_id: String,
}

fn read_funded_calls(session: &HarnessSession) -> BTreeMap<String, FundedCall> {
    session
        .state_value(FUNDED_CALLS_STATE_KEY)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .unwrap_or_default()
}

fn write_funded_calls(
    session: &HarnessSession,
    calls: &BTreeMap<String, FundedCall>,
) -> HarnessSession {
    if calls.is_empty() {
        return session.without_state_entry(FUNDED_CALLS_STATE_KEY);
    }
    session.with_state_entry(
        FUNDED_CALLS_STATE_KEY,
        serde_json::to_value(calls).expect("serializes"),
    )
}

/// Records that the owner funds `call_id` at `child_session_id` under `operation_id`. A child
/// runs one invocation at a time, so this replaces any earlier record for the same child.
pub fn record_funded_call(
    session: &HarnessSession,
    operation_id: &str,
    call_id: &str,
    child_session_id: &str,
) -> HarnessSession {
    let mut calls = read_funded_calls(session);
    calls.retain(|_, call| call.child_session_id != child_session_id);
    calls.insert(
        operation_id.to_string(),
        FundedCall {
            call_id: call_id.to_string(),
            child_session_id: child_session_id.to_string(),
        },
    );
    write_funded_calls(session, &calls)
}

/// Drops the record of `operation_id`: the call settled, or its last top-up was answered.
pub fn forget_funded_call(session: &HarnessSession, operation_id: &str) -> HarnessSession {
    let mut calls = read_funded_calls(session);
    if calls.remove(operation_id).is_none() {
        return session.clone();
    }
    write_funded_calls(session, &calls)
}

/// How the owner funds `call_id` at `child_session_id`, when it does.
#[derive(Clone, Debug, PartialEq)]
pub enum FundedInvocation {
    /// The owner's claimed handle addresses the child: the call can still be granted more.
    Claimed {
        owner_id: String,
        operation_id: String,
    },
    /// The owner funded the call and then released its handle (its run ended): nothing more.
    Released { operation_id: String },
}

/// How the owner funds `call_id` at `child_session_id`: through the claimed handle whose local
/// address is that session, or through a funded call whose handle it has released. `None`: the
/// owner never funded this call at this session.
pub fn funded_invocation(
    session: &HarnessSession,
    call_id: &str,
    child_session_id: &str,
) -> Option<FundedInvocation> {
    claimed_invocation(session, call_id, child_session_id).or_else(|| {
        read_funded_calls(session)
            .into_iter()
            .find(|(_, call)| call.call_id == call_id && call.child_session_id == child_session_id)
            .map(|(operation_id, _)| FundedInvocation::Released { operation_id })
    })
}

fn claimed_invocation(
    session: &HarnessSession,
    call_id: &str,
    child_session_id: &str,
) -> Option<FundedInvocation> {
    read_agent_handles(session.state.as_ref())
        .into_iter()
        .find_map(|handle| match handle {
            AgentHandle::Claimed {
                owner_id,
                call_id: Some(claimed_call),
                operation_id,
                address,
                ..
            } if claimed_call == call_id
                && !matches!(address, AgentAddress::Remote { .. })
                && address.session_id() == child_session_id =>
            {
                Some(FundedInvocation::Claimed {
                    owner_id,
                    operation_id,
                })
            }
            _ => None,
        })
}

/// The owner's answer to a child's one top-up, reserved on the child's live `operation`: its
/// share of the unreserved quota under the admission divisor `fanout`, so it never takes the
/// parent's held-back share or a sibling's. A resumed child's first request instead receives the
/// share reserved when it was resumed. `None` answers zero: the child was already topped up, or a
/// capped axis has nothing left.
pub fn grant_allowance_top_up(
    session: &HarnessSession,
    operation: &str,
    fanout: u32,
) -> (HarnessSession, Option<SessionRuntimeUsageLimits>) {
    match get_live_child_reservations(session).get(operation) {
        Some(held) if held.undelivered => {
            return (
                reserve_child_allowance(
                    session,
                    operation,
                    &Default::default(),
                    ChildReservationKind::Delivery,
                ),
                Some(held.amounts),
            );
        }
        Some(held) if held.topped_up => return (session.clone(), None),
        _ => {}
    }
    match allowance_amounts(&resolve_remaining_session_token_limits(session, fanout)) {
        Some(grant) => (
            reserve_child_allowance(session, operation, &grant, ChildReservationKind::TopUp),
            Some(grant),
        ),
        None => (session.clone(), None),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/token-budget.test.ts`.

    use super::*;
    use adam_harness::turn_tag_state::{
        TokenUsageTotals, TurnUsageState, bump_session_runtime_usage_limits, set_turn_usage_state,
    };
    use adam_harness::types::SessionLimits;

    fn create_session_with_usage(
        limits: Option<SessionLimits>,
        used_cost_usd: Option<f64>,
        used_input_tokens: Option<u64>,
        used_output_tokens: Option<u64>,
    ) -> HarnessSession {
        let base = HarnessSession {
            continuation_token: "http:test-session".into(),
            session_id: "test-session".into(),
            limits,
            ..Default::default()
        };
        if used_cost_usd.is_none() && used_input_tokens.is_none() && used_output_tokens.is_none() {
            return base;
        }
        let usage = TokenUsageTotals {
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost_usd: used_cost_usd.unwrap_or(0.0),
            input_tokens: used_input_tokens.unwrap_or(0),
            output_tokens: used_output_tokens.unwrap_or(0),
            saw_cost: used_cost_usd.is_some(),
        };
        set_turn_usage_state(
            &base,
            &TurnUsageState {
                turn: usage,
                session: usage,
                turn_id: "turn_0".into(),
            },
        )
    }

    fn limits(input: Option<u64>, output: Option<u64>, cost: Option<f64>) -> SessionLimits {
        SessionLimits {
            max_input_tokens_per_session: input,
            max_output_tokens_per_session: output,
            max_token_cost_usd_per_session: cost,
        }
    }

    fn axes(limits: &RunSessionLimits) -> (Option<u64>, Option<u64>) {
        (
            limits
                .max_input_tokens_per_session
                .as_ref()
                .and_then(Limit::value),
            limits
                .max_output_tokens_per_session
                .as_ref()
                .and_then(Limit::value),
        )
    }

    #[test]
    fn returns_false_axes_for_an_uncapped_session() {
        let resolved = resolve_remaining_session_token_limits(
            &create_session_with_usage(None, None, None, None),
            1,
        );
        assert_eq!(axes(&resolved), (None, None));
        assert_eq!(resolved.max_token_cost_usd_per_session, None);
    }

    #[test]
    fn returns_the_configured_limits_minus_accumulated_usage() {
        let session = create_session_with_usage(
            Some(limits(Some(1_000_000), Some(50_000), None)),
            None,
            Some(300_000),
            Some(20_000),
        );
        assert_eq!(
            axes(&resolve_remaining_session_token_limits(&session, 1)),
            (Some(700_000), Some(30_000))
        );
    }

    #[test]
    fn returns_the_full_limit_when_the_session_has_no_usage_yet() {
        let session =
            create_session_with_usage(Some(limits(Some(1_000_000), None, None)), None, None, None);
        assert_eq!(
            axes(&resolve_remaining_session_token_limits(&session, 1)),
            (Some(1_000_000), None)
        );
    }

    #[test]
    fn measures_a_delegated_grant_from_the_bumped_runtime_limit() {
        let exhausted = create_session_with_usage(
            Some(limits(Some(1_000_000), Some(100_000), None)),
            None,
            Some(1_100_000),
            Some(110_000),
        );
        let continued = bump_session_runtime_usage_limits(&exhausted);
        assert_eq!(
            axes(&resolve_remaining_session_token_limits(&continued, 1)),
            (Some(1_000_000), Some(100_000))
        );
    }

    #[test]
    fn clamps_an_overspent_axis_to_zero() {
        let session = create_session_with_usage(
            Some(limits(Some(100_000), None, None)),
            None,
            Some(150_000),
            None,
        );
        assert_eq!(
            axes(&resolve_remaining_session_token_limits(&session, 1)),
            (Some(0), None)
        );
    }

    #[test]
    fn splits_the_remaining_quota_across_the_batchs_delegated_calls() {
        let session = create_session_with_usage(
            Some(limits(Some(1_000_000), Some(50_000), None)),
            None,
            Some(100_000),
            Some(20_000),
        );
        assert_eq!(
            axes(&resolve_remaining_session_token_limits(&session, 3)),
            (Some(300_000), Some(10_000))
        );
    }

    #[test]
    fn splits_the_remaining_model_token_cost_budget_across_delegated_calls() {
        let session =
            create_session_with_usage(Some(limits(None, None, Some(1.5))), Some(0.3), None, None);
        let resolved = resolve_remaining_session_token_limits(&session, 3);
        assert_eq!(axes(&resolved), (None, None));
        let cost = resolved
            .max_token_cost_usd_per_session
            .as_ref()
            .and_then(Limit::value)
            .expect("cost limit");
        assert!((cost - 0.4).abs() < 1e-9, "expected ~0.4, got {cost}");
    }

    #[test]
    fn floors_uneven_splits_so_a_batch_can_never_exceed_the_remainder() {
        let session =
            create_session_with_usage(Some(limits(Some(100), None, None)), None, None, None);
        assert_eq!(
            axes(&resolve_remaining_session_token_limits(&session, 3)),
            (Some(33), None)
        );
    }

    #[test]
    fn treats_a_non_positive_fan_out_as_a_single_delegation() {
        let session =
            create_session_with_usage(Some(limits(Some(100), None, None)), None, None, None);
        assert_eq!(
            axes(&resolve_remaining_session_token_limits(&session, 0)),
            (Some(100), None)
        );
    }

    #[test]
    fn keeps_uncapped_parents_uncapped_regardless_of_fan_out() {
        let resolved = resolve_remaining_session_token_limits(
            &create_session_with_usage(None, None, None, None),
            5,
        );
        assert_eq!(axes(&resolved), (None, None));
    }

    #[test]
    fn marks_uncapped_axes_as_false() {
        let session = create_session_with_usage(
            Some(limits(None, Some(50_000), None)),
            None,
            None,
            Some(10_000),
        );
        assert_eq!(
            axes(&resolve_remaining_session_token_limits(&session, 1)),
            (None, Some(40_000))
        );
    }
}
