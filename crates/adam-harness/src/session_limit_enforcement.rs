//! Session token and token-cost limit policy for the tool-loop harness
//! (`harness/session-limit-enforcement.ts`).

use adam_protocol::{InputRequestedData, JsonObject, ModelMessage, RunMode, StreamEventBody};
use serde_json::json;

use crate::emission::{emit_failed_step, emit_turn_epilogue};
use crate::emission_state::{HarnessEmissionState, set_harness_emission_state};
use crate::error::{HarnessError, HarnessResult};
use crate::input_requests::append_pending_input_batch;
use crate::local_allowance::{
    RESERVATION_WAIT_KEY, child_allowance_ceiling, has_outstanding_allowances,
    pause_child_for_allowance, unreserved_quota,
};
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
        let used = get_session_token_usage(session);
        if child_allowance_ceiling(session)?.is_some_and(|limits| {
            limits
                .input_tokens
                .is_some_and(|limit| used.input_tokens >= limit)
                || limits
                    .output_tokens
                    .is_some_and(|limit| used.output_tokens >= limit)
                || limits.cost_usd.is_some_and(|limit| used.cost_usd >= limit)
        }) {
            let parked = pause_child_for_allowance(&session.with_history(messages.to_vec()), true)?;
            return Ok(Some(StepResult::park(parked)));
        }
        if crate::local_allowance::read_parent_allowances(session.state.as_ref())?
            .is_some_and(|ledger| !ledger.pending.is_empty())
            && session
                .state_value(RESERVATION_WAIT_KEY)
                .and_then(serde_json::Value::as_bool)
                != Some(true)
            && !unreserved_quota(session)?.exhausted()
        {
            return Ok(Some(StepResult::park(
                session
                    .with_history(messages.to_vec())
                    .with_state_entry(RESERVATION_WAIT_KEY, serde_json::Value::Bool(true)),
            )));
        }
        if has_outstanding_allowances(session)? && unreserved_quota(session)?.exhausted() {
            return Ok(Some(StepResult::park(
                session
                    .with_history(messages.to_vec())
                    .with_state_entry(RESERVATION_WAIT_KEY, serde_json::Value::Bool(true)),
            )));
        }
        return Ok(None);
    };
    // A zero limit is an exhausted quota inherited by a delegated task: fail the child and let
    // its parent reach the resumable limit gate.
    if violation.window() > 0.0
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
    let request = create_session_limit_continuation_request(&session.session_id, violation);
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
        emission_state = emit_turn_epilogue(
            emit,
            &emission_state,
            config.mode,
            &parked_session.continuation_token,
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
        )
        .await?;
    }
    let done = if config.mode == RunMode::Task {
        StepDone::error(message)
    } else {
        StepDone::output("")
    };
    Ok(StepResult::new(StepNext::Done(done), session.clone()))
}
