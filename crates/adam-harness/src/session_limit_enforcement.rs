//! Session token and token-cost limit policy for the tool-loop harness
//! (`harness/session-limit-enforcement.ts`).

use adam_protocol::{InputRequestedData, JsonObject, ModelMessage, RunMode, StreamEventBody};
use serde_json::json;

use crate::emission::{emit_failed_step, emit_turn_epilogue_with_history};
use crate::emission_state::{HarnessEmissionState, set_harness_emission_state};
use crate::error::{HarnessError, HarnessResult};
use crate::input_requests::append_pending_input_batch;
use crate::pending_input_batches::PendingInputBatchEvent;
use crate::session_limit_continuation::create_session_limit_continuation_request;
use crate::session_usage_limits::SessionUsageLimitViolation;
use crate::turn_tag_state::{
    bump_session_runtime_usage_limits, get_session_token_usage, get_session_usage_limit_violation,
};
use crate::types::{
    HarnessEmitFn, HarnessSession, StepDone, StepNext, StepResult, ToolLoopHarnessConfig,
};

const SESSION_TOKEN_LIMIT_REACHED_CODE: &str = "SESSION_TOKEN_LIMIT_REACHED";
const SESSION_TOKEN_COST_LIMIT_REACHED_CODE: &str = "SESSION_TOKEN_COST_LIMIT_REACHED";

/// A local child's one owner top-up for the current invocation (`callId`). The session layer
/// writes `available` when an owner-funded invocation starts, and `resuming` when the owner
/// resumes the child for a later invocation. The gate moves `available` at the ceiling to
/// `requested`, and `resuming` before any model call to `funding`. Once the owner answered, the
/// session layer moves `requested` to `spent` and a funded `funding` back to `available`, so a
/// resumed child keeps its one ceiling top-up. A new invocation the owner never funded is
/// `unfunded`: it keeps the ordinary session-limit behavior, and a later owner resume still funds
/// the child.
pub const ALLOWANCE_TOP_UP_STATE_KEY: &str = "eve.harness.allowanceTopUp";

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AllowanceTopUp {
    pub call_id: String,
    pub phase: AllowanceTopUpPhase,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AllowanceTopUpPhase {
    Available,
    Resuming,
    Requested,
    Funding,
    Spent,
    Unfunded,
}

impl AllowanceTopUpPhase {
    /// The session must ask the owner before the next model call.
    pub fn is_requested(self) -> bool {
        matches!(self, Self::Requested | Self::Funding)
    }
}

pub fn read_allowance_top_up(session: &HarnessSession) -> Option<AllowanceTopUp> {
    serde_json::from_value(session.state_value(ALLOWANCE_TOP_UP_STATE_KEY)?.clone()).ok()
}

/// The current invocation runs on an owner's reservation.
fn is_owner_funded(session: &HarnessSession) -> bool {
    read_allowance_top_up(session)
        .is_some_and(|top_up| top_up.phase != AllowanceTopUpPhase::Unfunded)
}

pub fn write_allowance_top_up(session: &HarnessSession, top_up: &AllowanceTopUp) -> HarnessSession {
    session.with_state_entry(
        ALLOWANCE_TOP_UP_STATE_KEY,
        serde_json::to_value(top_up).expect("serializes"),
    )
}

/// A local child at its allowance ceiling with its top-up still available, or a resumed child
/// not yet funded: the session marked to ask its owner once before any further model call.
pub fn request_allowance_top_up(session: &HarnessSession) -> Option<HarnessSession> {
    let top_up = read_allowance_top_up(session)?;
    let phase = match top_up.phase {
        AllowanceTopUpPhase::Available if get_session_usage_limit_violation(session).is_some() => {
            AllowanceTopUpPhase::Requested
        }
        AllowanceTopUpPhase::Resuming => AllowanceTopUpPhase::Funding,
        _ => return None,
    };
    Some(write_allowance_top_up(
        session,
        &AllowanceTopUp { phase, ..top_up },
    ))
}

/// Acts on a resolved session-limit continuation answer. Granted: bumps the runtime limits and
/// continues. Declined: raises the session-limit decline so the execution layer cancels the turn
/// tree. Returns `Ok(Err(result))` when the step must return `result`.
pub async fn apply_session_limit_continuation(
    config: &ToolLoopHarnessConfig,
    emit: Option<&HarnessEmitFn>,
    emission_state: &HarnessEmissionState,
    limit_continuation: Option<bool>,
    session: &HarnessSession,
) -> HarnessResult<Result<HarnessSession, StepResult>> {
    let Some(granted) = limit_continuation else {
        return Ok(Ok(session.clone()));
    };
    if granted {
        return Ok(Ok(bump_session_runtime_usage_limits(session)));
    }
    let can_settle_cancelled_park =
        config.mode == RunMode::Conversation || !session.continuation_token.is_empty();
    if !can_settle_cancelled_park {
        let result = match get_session_usage_limit_violation(session) {
            None => StepResult::new(StepNext::Done(StepDone::output("")), session.clone()),
            Some(violation) => {
                fail_session_usage_limit(config, emit, emission_state, session, &violation).await?
            }
        };
        return Ok(Err(result));
    }
    Err(HarnessError::session_limit_declined())
}

/// Pre-model-call gate for the session token budget. `None` when within budget.
pub async fn enforce_session_usage_limit(
    config: &ToolLoopHarnessConfig,
    emit: Option<&HarnessEmitFn>,
    emission_state: &HarnessEmissionState,
    messages: &[ModelMessage],
    session: &HarnessSession,
) -> HarnessResult<Option<StepResult>> {
    let Some(violation) = get_session_usage_limit_violation(session) else {
        return Ok(None);
    };
    // A zero limit is an exhausted quota inherited by a delegated task: fail the child and let its
    // parent reach the resumable limit gate. An owner-funded local child past its one top-up is
    // never offered a continuation either: it fails, and its workflow's `agent()` call gets the
    // error, while the parent keeps whatever it held back.
    if violation.window() > 0.0
        && !is_owner_funded(session)
        && let Some(emit) = emit
        && (config.mode == RunMode::Conversation
            || config
                .capabilities
                .is_some_and(|c| c.request_input == Some(true)))
    {
        return Ok(Some(
            park_on_session_usage_limit(
                config,
                emit,
                emission_state,
                messages,
                session,
                &violation,
            )
            .await?,
        ));
    }
    Ok(Some(
        fail_session_usage_limit(config, emit, emission_state, session, &violation).await?,
    ))
}

async fn park_on_session_usage_limit(
    config: &ToolLoopHarnessConfig,
    emit: &HarnessEmitFn,
    emission_state: &HarnessEmissionState,
    messages: &[ModelMessage],
    session: &HarnessSession,
    violation: &SessionUsageLimitViolation,
) -> HarnessResult<StepResult> {
    let request = create_session_limit_continuation_request(
        &session.session_id,
        emission_state.sequence,
        violation,
    );
    let mut emission_state = emission_state.clone();
    let parked_session = append_pending_input_batch(
        &session.with_history(messages.to_vec()),
        Some(PendingInputBatchEvent {
            sequence: emission_state.sequence,
            step_index: emission_state.step_index,
            turn_id: emission_state.turn_id.clone(),
        }),
        None,
        vec![request.clone()],
        None,
        Vec::new(),
    );
    let parked_session = crate::held_turn::latest_input(&parked_session)?;
    let parked_session =
        crate::prompt_selection::record_local_requests(&parked_session).unwrap_or(parked_session);
    crate::prompt_selection::publish_prompt_view(&parked_session)?;
    emit(
        StreamEventBody::InputRequested(InputRequestedData {
            requests: vec![request],
            sequence: emission_state.sequence,
            step_index: emission_state.step_index,
            turn_id: emission_state.turn_id.clone(),
        }),
        None,
    )
    .await?;
    if config.mode == RunMode::Conversation {
        emission_state = emit_turn_epilogue_with_history(
            emit,
            &emission_state,
            config.mode,
            &parked_session.continuation_token,
            &parked_session.history,
        )
        .await?;
    }
    Ok(StepResult::park(set_harness_emission_state(
        &parked_session,
        &emission_state,
    )))
}

fn format_session_limit_message(violation: &SessionUsageLimitViolation) -> String {
    match violation {
        SessionUsageLimitViolation::TokenCost { .. } => {
            "The session reached its configured model token-cost limit.".into()
        }
        other => format!(
            "The session reached its configured {} token limit.",
            other.kind()
        ),
    }
}

async fn fail_session_usage_limit(
    config: &ToolLoopHarnessConfig,
    emit: Option<&HarnessEmitFn>,
    emission_state: &HarnessEmissionState,
    session: &HarnessSession,
    violation: &SessionUsageLimitViolation,
) -> HarnessResult<StepResult> {
    let usage = get_session_token_usage(session);
    let message = format_session_limit_message(violation);
    let details: JsonObject = match violation {
        SessionUsageLimitViolation::TokenCost {
            limit_usd,
            used_cost_usd,
        } => json!({
            "costUsd": usage.cost_usd,
            "kind": "token-cost",
            "limitUsd": limit_usd,
            "usedCostUsd": used_cost_usd,
        }),
        SessionUsageLimitViolation::Input { limit, used_tokens }
        | SessionUsageLimitViolation::Output { limit, used_tokens } => json!({
            "inputTokens": usage.input_tokens,
            "kind": violation.kind(),
            "limit": limit,
            "outputTokens": usage.output_tokens,
            "usedTokens": used_tokens,
        }),
    }
    .as_object()
    .cloned()
    .unwrap_or_default();
    if let Some(emit) = emit {
        let code = if matches!(violation, SessionUsageLimitViolation::TokenCost { .. }) {
            SESSION_TOKEN_COST_LIMIT_REACHED_CODE
        } else {
            SESSION_TOKEN_LIMIT_REACHED_CODE
        };
        emit_failed_step(
            emit,
            emission_state,
            code,
            Some(details),
            &message,
            &session.session_id,
            None,
        )
        .await?;
    }
    // An owner-funded local child fails its delegating tool call rather than settling silently.
    let done = if config.mode == RunMode::Task || is_owner_funded(session) {
        StepDone::error(message)
    } else {
        StepDone::output("")
    };
    Ok(StepResult::new(StepNext::Done(done), session.clone()))
}
