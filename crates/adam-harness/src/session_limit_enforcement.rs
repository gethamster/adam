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
use crate::session_usage_limits::{SessionUsageLimitViolation, evaluate_session_usage_limit};
use crate::turn_tag_state::{approved_session_usage_window, set_session_usage_window};
use crate::types::{
    HarnessEmitFn, HarnessSession, StepDone, StepNext, StepResult, ToolLoopHarnessConfig,
};

const SESSION_USAGE_LIMIT_REACHED_CODE: &str = "SESSION_USAGE_LIMIT_REACHED";

/// Retired owner-funded quota state, retained only for checkpoint identification/refusal.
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

pub fn write_allowance_top_up(session: &HarnessSession, top_up: &AllowanceTopUp) -> HarnessSession {
    session.with_state_entry(
        ALLOWANCE_TOP_UP_STATE_KEY,
        serde_json::to_value(top_up).expect("serializes"),
    )
}

/// Native hydration removes only proven inactive legacy quota data after policy reconstruction.
/// Direct Harness callers must not silently turn remaining numeric authority into uncapped work.
pub(crate) fn reject_legacy_usage_authority(session: &HarnessSession) -> HarnessResult<()> {
    if session.limits.is_some()
        || [
            crate::turn_tag_state::SESSION_RUNTIME_USAGE_LIMIT_KEY,
            crate::turn_tag_state::CHILD_RESERVATIONS_STATE_KEY,
            ALLOWANCE_TOP_UP_STATE_KEY,
            "eve.harness.fundedCalls",
        ]
        .iter()
        .any(|key| session.state_value(key).is_some())
    {
        return Err(HarnessError::type_error(
            "This legacy session usage quota requires verified checkpoint migration before execution.",
        ));
    }
    Ok(())
}

/// Acts only on an already authorized owned pending budget answer. Continue advances the
/// approved window; a retry uses the native original input snapshot, not adopted failed spend.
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
        let window = match crate::usage_handoff::original_usage_window(&session.session_id)? {
            Some(original) => original,
            None => approved_session_usage_window(session.state.as_ref())?,
        };
        return Ok(Ok(set_session_usage_window(session, window)?));
    }
    let can_settle_cancelled_park =
        config.mode == RunMode::Conversation || !session.continuation_token.is_empty();
    if !can_settle_cancelled_park {
        let result =
            match evaluate_session_usage_limit(config.session_usage_limit.as_ref(), session)? {
                None => StepResult::new(StepNext::Done(StepDone::output("")), session.clone()),
                Some(violation) => {
                    fail_session_usage_limit(config, emit, emission_state, session, &violation)
                        .await?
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
    let Some(violation) =
        evaluate_session_usage_limit(config.session_usage_limit.as_ref(), session)?
    else {
        return Ok(None);
    };
    if let Some(emit) = emit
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

fn format_session_limit_message(_violation: &SessionUsageLimitViolation) -> String {
    "The session reached its configured usage limit.".into()
}

async fn fail_session_usage_limit(
    config: &ToolLoopHarnessConfig,
    emit: Option<&HarnessEmitFn>,
    emission_state: &HarnessEmissionState,
    session: &HarnessSession,
    violation: &SessionUsageLimitViolation,
) -> HarnessResult<StepResult> {
    let message = format_session_limit_message(violation);
    let details: JsonObject = match violation {
        SessionUsageLimitViolation::Usage { total, window, .. } => {
            json!({ "total": total, "window": window })
        }
        // These variants remain only for decoding/matching older pending budget prompts.
        _ => {
            return Err(HarnessError::type_error(
                "A retired numeric budget cannot authorize a model call.",
            ));
        }
    }
    .as_object()
    .cloned()
    .unwrap_or_default();
    if let Some(emit) = emit {
        emit_failed_step(
            emit,
            emission_state,
            SESSION_USAGE_LIMIT_REACHED_CODE,
            Some(details),
            &message,
            &session.session_id,
            None,
        )
        .await?;
    }
    // Task failures settle their delegating call with the current usage error.
    let done = if config.mode == RunMode::Task {
        StepDone::error(message)
    } else {
        StepDone::output("")
    };
    Ok(StepResult::new(StepNext::Done(done), session.clone()))
}
