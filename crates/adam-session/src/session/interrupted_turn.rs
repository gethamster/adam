//! Turn-local exhaustion settlement from the failed step's private applied-state receipt.

use super::turn::SessionExecution;
use super::turn_step_types::{DurableStepResult, TurnStepInput, TurnStepJournalInput};
use crate::error::{SessionError, SessionResult};
use adam_context::{ContextReaderExt, deserialize_context, serialize_context, share};
use adam_harness::emission_state::set_harness_emission_state;
use adam_harness::types::{SettledTurn, StepResult};
use adam_protocol::RunMode;
use adam_workflow::store::SessionCompletedSource;
use std::sync::Arc;

#[path = "interrupted_turn_history.rs"]
mod history;
#[path = "interrupted_turn_questions.rs"]
mod questions;

const MESSAGE: &str = "This turn failed before it finished. Send another message to continue.";

fn fatal(error: impl Into<SessionError>) -> adam_workflow::StepError {
    let error = error.into();
    if error.is_execution_ownership_lost() {
        adam_workflow::StepError::OwnershipLost
    } else {
        adam_workflow::StepError::fatal("The interrupted turn could not be settled safely.")
    }
}

/// A retained failed attempt cannot authorize another model call after the published owner ended.
pub(super) async fn ensure_no_published_outcome(
    writer: &adam_workflow::RunWritable,
    retained: &DurableStepResult,
) -> SessionResult<()> {
    let mut turn = retained.fields.session_state.emission_state.clone();
    turn.turn_id = adam_harness::active_turn_id::active_turn_id(&turn);
    history::ensure_unsettled(writer, &retained.fields.session_state.session_id, &turn).await
}

pub(crate) async fn recover(
    execution: &SessionExecution,
    input: TurnStepInput,
    failed_id: String,
) -> SessionResult<(DurableStepResult, SessionCompletedSource)> {
    let original = super::turn_step_codec::encode_input(&execution.ctx, &input)?;
    let mut payload = serde_json::to_value(TurnStepJournalInput::from(&input))?;
    payload
        .as_object_mut()
        .ok_or(SessionError::UnsupportedCheckpoint)?
        .insert(
            "interruptedStep".into(),
            serde_json::json!({"stepId":failed_id,"originalInput":original}),
        );
    let original_payload = payload.clone();
    let deps = execution.deps.clone();
    let abort = input.abort;
    let mode = execution.mode;
    let workflow = execution.ctx.clone();
    let step = execution
        .ctx
        .step("turnStep", payload, move |step, payload| {
            let (deps, abort, workflow) = (deps.clone(), abort.clone(), workflow.clone());
            async move {
                let complete =
                    super::turn_step_checkpoint::TurnStepCheckpoint::open(&step, &payload)
                        .await
                        .map_err(fatal)?;
                if let Some(value) = complete.load_complete().await.map_err(fatal)? {
                    return Ok(value);
                }
                let descriptor = &payload["interruptedStep"];
                let failed_id = descriptor["stepId"]
                    .as_str()
                    .ok_or_else(|| fatal(SessionError::UnsupportedCheckpoint))?;
                if let Some(value) = super::turn_step_checkpoint::TurnStepCheckpoint::load_failed(
                    &step,
                    failed_id,
                    &descriptor["originalInput"],
                )
                .await
                .map_err(fatal)?
                {
                    complete.save_complete(value.clone()).await.map_err(fatal)?;
                    return Ok(value);
                }
                let retained = super::turn_step_progress::ProgressJournal::failed(
                    &step,
                    failed_id,
                    &descriptor["originalInput"],
                )
                .await
                .map_err(fatal)?;
                let writable = step
                    .bind_writable(&deps.session_writable)
                    .map_err(adam_workflow::StepError::from)?;
                writable
                    .write_many(Vec::new())
                    .await
                    .map_err(adam_workflow::StepError::from)?;
                // The private completion log remains authoritative over uncertain effects. Recovery
                // may preserve their state but cannot clear a begin or grant a new model admission.
                let log = crate::inline_completion::CompletionLog::for_workflow(&workflow);
                log.validate().await.map_err(fatal)?;
                crate::inline_completion::authorization::validate_session(&log, Some(&step.run_id))
                    .await
                    .map_err(fatal)?;
                let held_answers =
                    adam_harness::approval_delivery_coordinator::held_answer_carriers(
                        retained.fields.session_state.session_state(),
                    );
                let publication = super::delivery_publication::DeliveryCapture::prepare(
                    &step,
                    &payload,
                    &[],
                    false,
                    &held_answers,
                )
                .await
                .map_err(fatal)?;
                let handoff = crate::usage_handoff::UsageHandoff::open(
                    &workflow,
                    &step,
                    &payload,
                    &step.run_id,
                )
                .await
                .map_err(fatal)?;
                let usage_capture = match &publication {
                    Some(publication) => handoff
                        .capture()
                        .clone()
                        .with_delivery_decision_sink(Arc::new(publication.clone())),
                    None => handoff.capture().clone(),
                };
                let result = usage_capture
                    .scope(async {
                        if abort.as_ref().is_some_and(|abort| abort.is_cancelled()) {
                            return Ok(retained);
                        }
                        settle(&retained, &deps, &writable, &log, abort.as_ref(), mode).await
                    })
                    .await
                    .map_err(fatal)?;
                if let Some(publication) = publication {
                    publication.finish().await.map_err(fatal)?;
                }
                handoff.persist_known_completion().await.map_err(fatal)?;
                let value = serde_json::to_value(result)
                    .map_err(|_| fatal(SessionError::UnsupportedCheckpoint))?;
                complete.save_complete(value.clone()).await.map_err(fatal)?;
                Ok(value)
            }
        });
    let step_id = step.step_id().to_string();
    let value = execution.inbox.with_pump(step).await?;
    let result = if execution.ctx.supports_session_continuations() {
        let wire = value.clone();
        execution
            .ctx
            .read_session_state(move |store, run_id| async move {
                super::turn_step_codec::decode_result(store.as_ref(), &run_id, wire)
                    .await
                    .map_err(|error| adam_workflow::WorldError::Storage(error.to_string()))
            })
            .await?
    } else {
        serde_json::from_value(value.clone())?
    };
    Ok((
        result,
        SessionCompletedSource {
            proof: None,
            step_id,
            input: original_payload,
            output: value,
        },
    ))
}

// A tolerant projection is useful for display, but cannot prove that failed work has no owner.
fn validated_pending_state(
    session: &adam_harness::types::HarnessSession,
) -> SessionResult<super::pending_turn_state::PendingTurnState> {
    use adam_harness::pending_input_batches::{
        LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY, PendingInputBatch,
    };
    fn checked<T: serde::de::DeserializeOwned>(
        session: &adam_harness::types::HarnessSession,
        key: &str,
    ) -> SessionResult<()> {
        if let Some(value) = session.state_value(key) {
            serde_json::from_value::<T>(value.clone())
                .map_err(|_| SessionError::UnsupportedCheckpoint)?;
        }
        Ok(())
    }
    checked::<adam_harness::authorization::PendingAuthorizationState>(
        session,
        adam_harness::authorization::PENDING_AUTHORIZATION_KEY,
    )?;
    checked::<adam_harness::coordination::PendingCoordinationBatch>(
        session,
        adam_harness::coordination::PENDING_COORDINATION_BATCH_KEY,
    )?;
    checked::<Vec<PendingInputBatch>>(session, PENDING_INPUT_BATCHES_KEY)?;
    checked::<PendingInputBatch>(session, LEGACY_PENDING_INPUT_BATCH_KEY)?;
    if session.state_value(PENDING_INPUT_BATCHES_KEY).is_some()
        && session
            .state_value(LEGACY_PENDING_INPUT_BATCH_KEY)
            .is_some()
    {
        return Err(SessionError::UnsupportedCheckpoint);
    }
    adam_harness::pending_input_batches::try_get_pending_input_batches(session.state.as_ref())
        .map_err(|_| SessionError::UnsupportedCheckpoint)?;
    Ok(super::pending_turn_state::derive_pending_state(session))
}

async fn settle(
    retained: &DurableStepResult,
    deps: &super::turn_step::TurnStepDependencies,
    writable: &adam_workflow::RunWritable,
    log: &crate::inline_completion::CompletionLog,
    abort: Option<&adam_definitions::context::CancelToken>,
    mode: RunMode,
) -> SessionResult<DurableStepResult> {
    log.check_admission().await?;
    let durable =
        crate::durable_session_store::read_durable_session(&retained.fields.session_state)?;
    let container = deserialize_context(retained.fields.serialized_context.clone()).await?;
    let adapter = container
        .get(&adam_runtime::runtime_context_keys::CHANNEL_KEY)
        .cloned()
        .ok_or(SessionError::UnsupportedCheckpoint)?;
    let bundle = container
        .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
        .cloned()
        .ok_or(SessionError::UnsupportedCheckpoint)?;
    let effective =
        crate::effective_agent_config::resolve_effective_agent_runtime(&bundle, &container)?;
    let mut session = super::hydrate_durable_session(
        &durable,
        &effective.turn_agent,
        effective.threshold_percent,
    )?;
    session = crate::inline_completion::authorization::fold(log, &session).await?;
    let pending = validated_pending_state(&session)?;
    let mut emission = retained.fields.session_state.emission_state.clone();
    emission.turn_id = adam_harness::active_turn_id::active_turn_id(&emission);
    // Runtime effects and credential/approval owners remain fenced. Only the exact native
    // local question publication may use the existing withdrawal path below.
    if pending.has_pending_authorization
        || pending
            .pending_coordination_call_ids
            .as_ref()
            .is_some_and(|ids| !ids.is_empty())
    {
        return Err(SessionError::UnsupportedCheckpoint);
    }
    let retire_questions = if pending.has_pending_input_batch {
        let requester = container
            .get(&adam_context::keys::AUTH_KEY)
            .and_then(|auth| auth.as_ref())
            .filter(|auth| auth.principal_type != "anonymous");
        questions::verify(&session, &emission, writable.run_id(), requester)?;
        true
    } else {
        false
    };
    let ctx = share(container);
    let projection = adam_context::session_provider::derive_session(&ctx, session.state.as_ref())
        .map_err(SessionError::Other)?;
    ctx.lock()
        .set_virtual_context(&adam_context::keys::SESSION_KEY, projection);
    let sink = super::event_sink::create_session_event_sink_with_cancellation(
        super::event_sink::SessionEventSinkInput {
            adapter,
            ctx: ctx.clone(),
            agent_id: effective.turn_agent.id,
            agent_name: bundle
                .resolved_agent()
                .config
                .as_ref()
                .map(|config| config.name.clone()),
            hook_registry: Arc::new(bundle.hook_registry().clone()),
            session_writable: writable.clone(),
            session_id: session.session_id.clone(),
            extensions: deps.extensions.clone(),
            is_first_turn: false,
        },
        super::event_sink::HookTurnCancellation::Ineligible,
    );
    history::ensure_unsettled(writable, &session.session_id, &emission).await?;
    if abort.is_some_and(adam_definitions::context::CancelToken::is_cancelled) {
        return Ok(retained.clone());
    }
    if retire_questions {
        session = adam_harness::clear_context::retire_cancelled_questions(
            &session,
            &emission.turn_id,
            &sink.handle_event,
        )
        .await?;
        if validated_pending_state(&session)?.has_pending_input_batch {
            return Err(SessionError::UnsupportedCheckpoint);
        }
        let projection =
            adam_context::session_provider::derive_session(&ctx, session.state.as_ref())
                .map_err(SessionError::Other)?;
        ctx.lock()
            .set_virtual_context(&adam_context::keys::SESSION_KEY, projection);
        if abort.is_some_and(adam_definitions::context::CancelToken::is_cancelled) {
            let mut cancelled = retained.clone();
            cancelled.fields.session_state =
                crate::durable_session_store::create_durable_session_state(&session);
            cancelled.fields.serialized_context = serialize_context(&ctx.lock())?;
            return Ok(cancelled);
        }
    }
    let id = adam_harness::error::create_error_id();
    tracing::error!(error_name="Error",error_id=%id,session_id=%session.session_id,turn_id=%emission.turn_id,"turn failed after native step retries");
    let details = serde_json::json!({"errorId":id})
        .as_object()
        .unwrap()
        .clone();
    let emission = adam_harness::emission::emit_recoverable_failed_turn(
        &sink.handle_event,
        &emission,
        "TURN_FAILED",
        Some(details),
        MESSAGE,
        &session.continuation_token,
        None,
    )
    .await?;
    session.output_schema = None;
    session = set_harness_emission_state(&session, &emission);
    let result = StepResult::park(session).with_settled_turn(SettledTurn {
        output: MESSAGE.into(),
        is_error: Some(true),
        usage: None,
        notify_caller: None,
    });
    let mut projected = super::turn_step_result::resolve_session_step_result_for_turn(
        &result,
        serialize_context(&ctx.lock())?,
        mode,
        &retained.fields.serialized_context,
        None,
        false,
    )?;
    projected.fields.background_tasks = retained.fields.background_tasks.clone();
    projected.fields.background_task_context = retained.fields.background_task_context.clone();
    projected.fields.background_task_state = retained.fields.background_task_state.clone();
    Ok(projected)
}

#[cfg(test)]
mod pending_state_tests {
    use super::*;
    use adam_harness::pending_input_batches::{
        LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY,
    };
    #[test]
    fn recovery_distinguishes_empty_collections_from_malformed_or_shadowed_owners() {
        let empty = adam_harness::types::HarnessSession::default()
            .with_state_entry(PENDING_INPUT_BATCHES_KEY, serde_json::json!([]));
        assert_eq!(
            validated_pending_state(&empty).unwrap(),
            super::super::pending_turn_state::PendingTurnState::default()
        );
        let empty_batch = serde_json::json!({"requests":[],"responseMessages":[]});
        let shadowed = empty.with_state_entry(LEGACY_PENDING_INPUT_BATCH_KEY, empty_batch.clone());
        assert!(validated_pending_state(&shadowed).is_err());
        let legacy = adam_harness::types::HarnessSession::default()
            .with_state_entry(LEGACY_PENDING_INPUT_BATCH_KEY, empty_batch);
        assert!(
            validated_pending_state(&legacy)
                .unwrap()
                .has_pending_input_batch,
            "a valid retained legacy batch keeps its existing pending status"
        );
        for malformed in [
            serde_json::json!({}),
            serde_json::json!([{}]),
            serde_json::json!([null]),
        ] {
            assert!(
                validated_pending_state(
                    &empty.with_state_entry(PENDING_INPUT_BATCHES_KEY, malformed)
                )
                .is_err()
            );
        }
    }
}
