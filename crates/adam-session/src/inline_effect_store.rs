//! Native inline completion uses indexed effect rows. The old stream is read only at import;
//! acknowledged history is never folded to admit the next model/tool operation.
use super::{CompletionBinding, CompletionLog, Record, invalid};
use adam_harness::HarnessResult;
use adam_workflow::{
    SessionEffectCommit, SessionEffectKey, SessionEffectPhase, SessionEffectRecord,
    SessionEffectUsage, StepCtx,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const PREFIX: &str = "inline-effect:";
fn import_key() -> SessionEffectKey {
    SessionEffectKey {
        step_id: "inline-import-v2".into(),
        attempt: 1,
        ordinal: 0,
    }
}
fn key(binding: &CompletionBinding) -> HarnessResult<SessionEffectKey> {
    let value = match binding {
        CompletionBinding::Tool(b) => serde_json::to_value((
            &b.run_id,
            &b.session_id,
            &b.node_id,
            &b.source,
            &b.tool_name,
            &b.tool_call_id,
        )),
        CompletionBinding::Channel(b) => serde_json::to_value(b),
        CompletionBinding::Authorization(b) => {
            serde_json::to_value(("authorization", b.attempt_id()))
        }
    }
    .map_err(|_| invalid())?;
    let digest = hex::encode(Sha256::digest(
        serde_json::to_vec(&value).map_err(|_| invalid())?,
    ));
    Ok(SessionEffectKey {
        step_id: format!("{PREFIX}{digest}"),
        attempt: 1,
        ordinal: 0,
    })
}
fn parts(record: Record) -> (CompletionBinding, bool) {
    match record {
        Record::Begin { binding } => (CompletionBinding::Tool(binding), false),
        Record::Acknowledge { binding } => (CompletionBinding::Tool(binding), true),
        Record::ChannelBegin { binding } => (CompletionBinding::Channel(binding), false),
        Record::ChannelAcknowledge { binding } => (CompletionBinding::Channel(binding), true),
        Record::AuthorizationBegin { binding } => {
            (CompletionBinding::Authorization(binding), false)
        }
        Record::AuthorizationAcknowledge { binding } => {
            (CompletionBinding::Authorization(binding), true)
        }
    }
}
fn begin_record(binding: CompletionBinding) -> Record {
    match binding {
        CompletionBinding::Tool(binding) => Record::Begin { binding },
        CompletionBinding::Channel(binding) => Record::ChannelBegin { binding },
        CompletionBinding::Authorization(binding) => Record::AuthorizationBegin { binding },
    }
}
async fn commit(step: &StepCtx, effect: SessionEffectRecord) -> HarnessResult<()> {
    let owner = step.owner.as_ref().ok_or_else(invalid)?;
    let request = SessionEffectCommit {
        key: format!("{}:{}", effect.key.step_id, effect.revision),
        effects: vec![effect],
        appends: Vec::new(),
    };
    let store = step.engine().store();
    match store
        .commit_session_effects_owned(&step.run_id, request.clone(), owner)
        .await
    {
        Ok(receipt) if receipt.commit == request => Ok(()),
        _ => {
            // Verify exact immutable evidence after a lost acknowledgement, then fence again.
            if store
                .load_session_effect_receipt(&step.run_id, &request.key)
                .await
                .map_err(|_| invalid())?
                .is_none_or(|saved| saved.commit != request)
            {
                return Err(invalid());
            }
            let saved = store
                .commit_session_effects_owned(&step.run_id, request.clone(), owner)
                .await
                .map_err(|_| invalid())?;
            if saved.commit != request {
                return Err(invalid());
            }
            Ok(())
        }
    }
}
async fn admitted(
    step: &StepCtx,
    key: SessionEffectKey,
    input: serde_json::Value,
) -> HarnessResult<SessionEffectRecord> {
    let store = step.engine().store();
    let reference = store
        .put_journal_value_owned(
            &step.run_id,
            input,
            step.owner.as_ref().ok_or_else(invalid)?,
        )
        .await
        .map_err(|_| invalid())?;
    let mut effect = match store
        .load_session_effect(&step.run_id, &key)
        .await
        .map_err(|_| invalid())?
    {
        Some(effect) if effect.input == reference => effect,
        Some(_) => return Err(invalid()),
        None => {
            let effect = SessionEffectRecord {
                key,
                revision: 1,
                phase: SessionEffectPhase::Prepared,
                input: reference,
                result: None,
                evidence: None,
                progress: None,
                usage: SessionEffectUsage::Unknown,
            };
            commit(step, effect.clone()).await?;
            effect
        }
    };
    if effect.phase == SessionEffectPhase::Prepared {
        effect.revision += 1;
        effect.phase = SessionEffectPhase::Admitted;
        commit(step, effect.clone()).await?;
    }
    Ok(effect)
}
async fn acknowledge(step: &StepCtx, mut effect: SessionEffectRecord) -> HarnessResult<()> {
    let result = step
        .engine()
        .store()
        .put_journal_value_owned(
            &step.run_id,
            serde_json::json!({"acknowledged":true}),
            step.owner.as_ref().ok_or_else(invalid)?,
        )
        .await
        .map_err(|_| invalid())?;
    if effect.phase == SessionEffectPhase::Completed {
        if effect.result.as_ref() != Some(&result) {
            return Err(invalid());
        }
        return commit(step, effect).await;
    }
    if effect.phase != SessionEffectPhase::Admitted {
        return Err(invalid());
    }
    effect.revision += 1;
    effect.phase = SessionEffectPhase::Completed;
    effect.result = Some(result);
    commit(step, effect).await
}
async fn ensure_import(log: &CompletionLog, step: &StepCtx) -> HarnessResult<()> {
    let store = step.engine().store();
    if let Some(marker) = store
        .load_session_effect(&step.run_id, &import_key())
        .await
        .map_err(|_| invalid())?
    {
        if marker.phase == SessionEffectPhase::Completed {
            if store
                .get_journal_value(&step.run_id, &marker.input)
                .await
                .map_err(|_| invalid())?
                != serde_json::json!({"version":2,"kind":"inline-import"})
            {
                return Err(invalid());
            }
            return Ok(());
        }
    }
    let legacy = log.legacy_records().await?;
    // No historical unknown operation is made replayable by migration.
    if legacy.values().any(|(binding, complete)| !complete || matches!(binding, CompletionBinding::Authorization(b) if b.session_id() != step.run_id)) { return Err(invalid()); }
    for (binding, _) in legacy.into_values() {
        let key = key(&binding)?;
        let record = begin_record(binding);
        let effect = admitted(
            step,
            key,
            serde_json::to_value(record).map_err(|_| invalid())?,
        )
        .await?;
        acknowledge(step, effect).await?;
    }
    let effect = admitted(
        step,
        import_key(),
        serde_json::json!({"version":2,"kind":"inline-import"}),
    )
    .await?;
    acknowledge(step, effect).await
}
async fn decode(
    step: &StepCtx,
    effect: SessionEffectRecord,
) -> HarnessResult<(CompletionBinding, bool)> {
    let value = step
        .engine()
        .store()
        .get_journal_value(&step.run_id, &effect.input)
        .await
        .map_err(|_| invalid())?;
    let record: Record = serde_json::from_value(value).map_err(|_| invalid())?;
    let (binding, ack) = parts(record);
    if ack || key(&binding)? != effect.key || !binding.valid_for_run(&step.run_id) {
        return Err(invalid());
    }
    let complete = effect.phase == SessionEffectPhase::Completed;
    if complete {
        let result = effect.result.ok_or_else(invalid)?;
        if step
            .engine()
            .store()
            .get_journal_value(&step.run_id, &result)
            .await
            .map_err(|_| invalid())?
            != serde_json::json!({"acknowledged":true})
        {
            return Err(invalid());
        }
    }
    Ok((binding, complete))
}
pub(super) async fn pending(
    log: &CompletionLog,
    step: &StepCtx,
) -> HarnessResult<BTreeMap<String, (CompletionBinding, bool)>> {
    ensure_import(log, step).await?;
    let mut after = None;
    let mut records = BTreeMap::new();
    loop {
        let page = step
            .engine()
            .store()
            .pending_session_effects(&step.run_id, after.as_ref(), 128)
            .await
            .map_err(|_| invalid())?;
        if page.is_empty() {
            break;
        }
        for effect in page {
            after = Some(effect.key.clone());
            if effect.key.step_id.starts_with(PREFIX) {
                let (binding, complete) = decode(step, effect).await?;
                records.insert(binding.lease_id().to_string(), (binding, complete));
            }
        }
    }
    Ok(records)
}
pub(super) async fn lookup(
    log: &CompletionLog,
    step: &StepCtx,
    binding: &CompletionBinding,
) -> HarnessResult<Option<(CompletionBinding, bool)>> {
    ensure_import(log, step).await?;
    match step
        .engine()
        .store()
        .load_session_effect(&step.run_id, &key(binding)?)
        .await
        .map_err(|_| invalid())?
    {
        Some(effect) => Ok(Some(decode(step, effect).await?)),
        None => Ok(None),
    }
}
pub(super) async fn authorization(
    log: &CompletionLog,
    step: &StepCtx,
    attempt: &str,
) -> HarnessResult<Option<(CompletionBinding, bool)>> {
    ensure_import(log, step).await?;
    let digest = hex::encode(Sha256::digest(
        serde_json::to_vec(&("authorization", attempt)).map_err(|_| invalid())?,
    ));
    let key = SessionEffectKey {
        step_id: format!("{PREFIX}{digest}"),
        attempt: 1,
        ordinal: 0,
    };
    match step
        .engine()
        .store()
        .load_session_effect(&step.run_id, &key)
        .await
        .map_err(|_| invalid())?
    {
        Some(effect) => Ok(Some(decode(step, effect).await?)),
        None => Ok(None),
    }
}
pub(super) async fn append(
    log: &CompletionLog,
    step: &StepCtx,
    record: Record,
) -> HarnessResult<()> {
    ensure_import(log, step).await?;
    let (binding, ack) = parts(record);
    if !binding.valid_for_run(&step.run_id) {
        return Err(invalid());
    }
    let key = key(&binding)?;
    let record = begin_record(binding);
    let value = serde_json::to_value(record).map_err(|_| invalid())?;
    if serde_json::to_vec(&value).map_err(|_| invalid())?.len() > super::MAX_RECORD_BYTES {
        return Err(invalid());
    }
    if ack {
        let effect = step
            .engine()
            .store()
            .load_session_effect(&step.run_id, &key)
            .await
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        if step
            .engine()
            .store()
            .get_journal_value(&step.run_id, &effect.input)
            .await
            .map_err(|_| invalid())?
            != value
        {
            return Err(invalid());
        }
        acknowledge(step, effect).await
    } else {
        if step
            .engine()
            .store()
            .load_session_effect(&step.run_id, &key)
            .await
            .map_err(|_| invalid())?
            .is_some()
        {
            return Err(invalid());
        }
        let _ = admitted(step, key, value).await?;
        Ok(())
    }
}
