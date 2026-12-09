//! Completion evidence for one native turn evaluation. The result is committed before the
//! executor's StepCompleted acknowledgement, so a takeover adopts it without evaluating again.
use crate::error::{SessionError, SessionResult};
use adam_protocol::JsonValue;
use adam_workflow::{
    JournalValueRef, SessionEffectCommit, SessionEffectKey, SessionEffectPhase,
    SessionEffectRecord, SessionEffectUsage, StepCtx, WorldError,
};

// Provider and tool effects use their own ordinals; this slot owns the enclosing evaluation.
const EVALUATION: u64 = u64::MAX;

fn invalid() -> SessionError {
    SessionError::message("The saved turn outcome could not be verified.")
}

fn key(step_id: &str, attempt: u32) -> SessionEffectKey {
    SessionEffectKey {
        step_id: step_id.into(),
        attempt,
        ordinal: EVALUATION,
    }
}

async fn commit(step: &StepCtx, effect: SessionEffectRecord) -> SessionResult<()> {
    let owner = step
        .owner
        .as_ref()
        .ok_or(WorldError::ExecutionOwnershipLost)?;
    let request = SessionEffectCommit {
        key: format!(
            "turn-evaluation:{}:{}:{}",
            effect.key.step_id, effect.key.attempt, effect.revision
        ),
        effects: vec![effect],
        appends: Vec::new(),
    };
    let store = step.engine().store();
    match store
        .commit_session_effects_owned(&step.run_id, request.clone(), owner)
        .await
    {
        Ok(receipt) if receipt.commit == request => Ok(()),
        Err(WorldError::ExecutionOwnershipLost) => Err(WorldError::ExecutionOwnershipLost.into()),
        result => {
            // A lost acknowledgement never authorizes another evaluation. Verify the exact
            // receipt, then fence the successful observation with the same idempotent commit.
            let saved = store
                .load_session_effect_receipt(&step.run_id, &request.key)
                .await?;
            if saved.is_some_and(|receipt| receipt.commit == request) {
                let receipt = store
                    .commit_session_effects_owned(&step.run_id, request.clone(), owner)
                    .await?;
                if receipt.commit == request {
                    return Ok(());
                }
            }
            match result {
                Err(error) => Err(error.into()),
                _ => Err(invalid()),
            }
        }
    }
}

pub(crate) async fn open(step: &StepCtx, input: &JsonValue) -> SessionResult<JournalValueRef> {
    let owner = step
        .owner
        .as_ref()
        .ok_or(WorldError::ExecutionOwnershipLost)?;
    let store = step.engine().store();
    let reference = store
        .put_journal_value_owned(&step.run_id, input.clone(), owner)
        .await?;
    Ok(reference)
}

pub(crate) async fn prepare(
    step: &StepCtx,
    reference: &JournalValueRef,
) -> SessionResult<SessionEffectRecord> {
    let store = step.engine().store();
    match store
        .load_session_effect(&step.run_id, &key(&step.step_id, step.attempt))
        .await?
    {
        Some(effect)
            if effect.input == *reference && effect.phase == SessionEffectPhase::Prepared =>
        {
            Ok(effect)
        }
        Some(_) => Err(invalid()),
        None => {
            let effect = SessionEffectRecord {
                key: key(&step.step_id, step.attempt),
                revision: 1,
                phase: SessionEffectPhase::Prepared,
                input: reference.clone(),
                result: None,
                evidence: None,
                progress: None,
                usage: SessionEffectUsage::Unknown,
            };
            commit(step, effect.clone()).await?;
            Ok(effect)
        }
    }
}

pub(super) async fn begin(step: &StepCtx, reference: &JournalValueRef) -> SessionResult<()> {
    let mut effect = prepare(step, reference).await?;
    if effect.phase == SessionEffectPhase::Prepared {
        effect.revision += 1;
        effect.phase = SessionEffectPhase::Admitted;
        commit(step, effect).await?;
    }
    Ok(())
}

pub(super) async fn load(
    step: &StepCtx,
    step_id: &str,
    max_attempt: u32,
    input: &JournalValueRef,
) -> SessionResult<Option<JsonValue>> {
    if max_attempt == 0 || max_attempt > adam_workflow::DEFAULT_STEP_MAX_RETRIES + 1 {
        return Err(invalid());
    }
    let store = step.engine().store();
    let mut completed: Option<JournalValueRef> = None;
    for attempt in 1..=max_attempt {
        let effect_key = key(step_id, attempt);
        if let Some(effect) = store.load_session_effect(&step.run_id, &effect_key).await? {
            if effect.key != effect_key || effect.input != *input || effect.revision == 0 {
                return Err(invalid());
            }
            if effect.phase == SessionEffectPhase::Completed {
                let result = effect.result.ok_or_else(invalid)?;
                if completed.as_ref().is_some_and(|prior| prior != &result) {
                    return Err(invalid());
                }
                completed = Some(result);
            } else if effect.result.is_some() {
                return Err(invalid());
            }
        }
    }
    match completed {
        Some(reference) => {
            let value = store.get_journal_value(&step.run_id, &reference).await?;
            super::turn_step_codec::validate_result(&value, &step.run_id)?;
            Ok(Some(value))
        }
        None => Ok(None),
    }
}

pub(super) async fn save(
    step: &StepCtx,
    input: &JournalValueRef,
    value: JsonValue,
) -> SessionResult<()> {
    if let Some(saved) = load(step, &step.step_id, step.attempt, input).await? {
        return if saved == value {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    super::turn_step_codec::validate_result(&value, &step.run_id)?;
    let owner = step
        .owner
        .as_ref()
        .ok_or(WorldError::ExecutionOwnershipLost)?;
    let store = step.engine().store();
    let mut effect = store
        .load_session_effect(&step.run_id, &key(&step.step_id, step.attempt))
        .await?
        .ok_or_else(invalid)?;
    if effect.input != *input || effect.phase != SessionEffectPhase::Admitted {
        return Err(invalid());
    }
    effect.result = Some(
        store
            .put_journal_value_owned(&step.run_id, value, owner)
            .await?,
    );
    effect.phase = SessionEffectPhase::Completed;
    effect.revision += 1;
    commit(step, effect).await
}

pub(super) async fn interrupt_prior(step: &StepCtx, input: &JournalValueRef) -> SessionResult<()> {
    for attempt in 1..step.attempt {
        let Some(mut effect) = step
            .engine()
            .store()
            .load_session_effect(&step.run_id, &key(&step.step_id, attempt))
            .await?
        else {
            continue;
        };
        if effect.input != *input {
            return Err(invalid());
        }
        if effect.phase == SessionEffectPhase::Admitted {
            effect.revision += 1;
            effect.phase = SessionEffectPhase::Interrupted;
            commit(step, effect).await?;
        }
    }
    Ok(())
}

/// Usage evidence does not prove an external result. Only a never-admitted preparation may
/// be retired and evaluated anew; a completed result is adopted before this method is called.
pub(crate) async fn verify_unadmitted_prior(
    step: &StepCtx,
    input: &JournalValueRef,
) -> SessionResult<()> {
    for attempt in 1..step.attempt {
        let Some(mut effect) = step
            .engine()
            .store()
            .load_session_effect(&step.run_id, &key(&step.step_id, attempt))
            .await?
        else {
            // This schema's evaluator admits no external execution before its effect row.
            continue;
        };
        if effect.input != *input {
            return Err(invalid());
        }
        match effect.phase {
            SessionEffectPhase::Prepared => {
                effect.phase = SessionEffectPhase::Abandoned;
                effect.revision += 1;
                commit(step, effect).await?;
            }
            SessionEffectPhase::Abandoned => {}
            SessionEffectPhase::Admitted | SessionEffectPhase::Interrupted => {
                interrupt_prior(step, input).await?;
                return Err(SessionError::EffectOutcomeUnknown);
            }
            SessionEffectPhase::Completed => return Err(invalid()),
        }
    }
    Ok(())
}

pub(crate) async fn current(step: &StepCtx) -> SessionResult<Option<SessionEffectRecord>> {
    Ok(step
        .engine()
        .store()
        .load_session_effect(&step.run_id, &key(&step.step_id, step.attempt))
        .await?)
}

/// Advances the current evidence pointer under the same ownership fence and effect revision
/// as admission/result. Immutable content is written first; a lost ACK reconciles this record.
pub(crate) async fn observe(
    step: &StepCtx,
    input: &JournalValueRef,
    evidence: JsonValue,
    usage: Option<JsonValue>,
) -> SessionResult<()> {
    let mut effect = current(step).await?.ok_or_else(invalid)?;
    if effect.input != *input
        || !matches!(
            effect.phase,
            SessionEffectPhase::Prepared | SessionEffectPhase::Admitted
        )
    {
        return Err(invalid());
    }
    let owner = step
        .owner
        .as_ref()
        .ok_or(WorldError::ExecutionOwnershipLost)?;
    let store = step.engine().store();
    let evidence = store
        .put_journal_value_owned(&step.run_id, evidence, owner)
        .await?;
    let usage = match usage {
        Some(value) => SessionEffectUsage::Observed(
            store
                .put_journal_value_owned(&step.run_id, value, owner)
                .await?,
        ),
        None => effect.usage.clone(),
    };
    if effect.evidence.as_ref() == Some(&evidence) && effect.usage == usage {
        return commit(step, effect).await;
    }
    effect.evidence = Some(evidence);
    effect.usage = usage;
    effect.revision += 1;
    commit(step, effect).await
}

/// Keep partial applied state with the operation that produced it. This is never a result.
pub(super) async fn save_progress(
    step: &StepCtx,
    input: &JournalValueRef,
    value: JsonValue,
) -> SessionResult<()> {
    let mut effect = current(step).await?.ok_or_else(invalid)?;
    if effect.input != *input || effect.phase != SessionEffectPhase::Admitted {
        return Err(invalid());
    }
    super::turn_step_codec::validate_result(&value, &step.run_id)?;
    let owner = step
        .owner
        .as_ref()
        .ok_or(WorldError::ExecutionOwnershipLost)?;
    let reference = step
        .engine()
        .store()
        .put_journal_value_owned(&step.run_id, value, owner)
        .await?;
    if let Some(prior) = &effect.progress {
        return if prior == &reference {
            commit(step, effect).await
        } else {
            Err(invalid())
        };
    }
    effect.progress = Some(reference);
    effect.revision += 1;
    commit(step, effect).await
}

pub(super) async fn load_progress(
    step: &StepCtx,
    source: &str,
    attempt: u32,
    input: &JournalValueRef,
) -> SessionResult<Option<super::turn_step_types::DurableStepResult>> {
    let store = step.engine().store();
    let Some(effect) = store
        .load_session_effect(&step.run_id, &key(source, attempt))
        .await?
    else {
        return Ok(None);
    };
    if effect.input != *input || effect.key != key(source, attempt) {
        return Err(invalid());
    }
    let Some(reference) = effect.progress else {
        return Ok(None);
    };
    let value = store.get_journal_value(&step.run_id, &reference).await?;
    let result = super::turn_step_codec::decode_result(store.as_ref(), &step.run_id, value).await?;
    if !matches!(
        result.action,
        super::turn_step_types::DurableStepAction::Cancelled
    ) {
        return Err(invalid());
    }
    Ok(Some(result))
}
