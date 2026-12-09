//! Pending usage from one native Session step attempt, separate from its public sink.
//!
//! Successful `StepCompleted` is the acknowledgement: every retry has the same original input,
//! and a later step ID never reads this step's private namespace. Totals remain TurnUsageState.
use std::collections::BTreeMap;

use adam_harness::turn_tag_state::{
    TokenUsageDelta, accumulate_session_usage, accumulate_turn_usage, get_turn_usage_state,
    mark_session_usage_reported, set_turn_usage_state,
};
use adam_harness::types::HarnessSession;
use adam_harness::usage_handoff::{
    MAX_CONTRIBUTIONS, MAX_OWNER_BYTES, MAX_RECORD_BYTES, ModelAttemptFact, ModelAttemptOutcome,
    UsageHandoffCapture, UsageTarget,
};
use adam_protocol::JsonValue;
use adam_workflow::{DEFAULT_STEP_MAX_RETRIES, RunWritable, StepCtx, StepStatus, WorkflowCtx};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::durable_session_store::{
    DurableSessionState, read_durable_session, replace_durable_session_snapshot,
};
use crate::error::{SessionError, SessionResult};

const VERSION: u32 = 2;
const MANUAL_COMPACTION_VERSION: u32 = 3;
const LEGACY_VERSION: u32 = 1;
const MAX_ATTEMPTS: u32 = DEFAULT_STEP_MAX_RETRIES + 1;
const MAX_CHUNKS: usize = MAX_ATTEMPTS as usize * 2;
const NAMESPACE: &str = "eve.internal.session-usage-handoff.v1";

fn invalid() -> SessionError {
    SessionError::message(
        "The prior Session usage handoff could not be verified; new execution is blocked.",
    )
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    ordinal: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    step_index: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    attempt_index: Option<u32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    session_only: bool,
    summary_ordinal: Option<u32>,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_tokens: Option<u64>,
    cache_write_tokens: Option<u64>,
    cost_usd: Option<f64>,
}

impl Observation {
    fn delta(&self) -> TokenUsageDelta {
        TokenUsageDelta {
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cache_read_tokens: self.cache_read_tokens,
            cache_write_tokens: self.cache_write_tokens,
            cost_usd: self.cost_usd,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u32,
    run_id: String,
    session_id: String,
    step_id: String,
    input_sha256: String,
    attempt: u32,
    reserved: u32,
    observations: Vec<Observation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    models: Option<Vec<ModelAttemptFact>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    projected_models: Option<Vec<String>>,
}

impl Record {
    fn from_snapshot(
        step: &StepCtx,
        input_sha256: &str,
        manual_compaction: bool,
        snapshot: adam_harness::usage_handoff::UsageSnapshot,
    ) -> Self {
        Record {
            version: if manual_compaction {
                MANUAL_COMPACTION_VERSION
            } else {
                VERSION
            },
            run_id: step.run_id.clone(),
            session_id: step.run_id.clone(),
            step_id: step.step_id.clone(),
            input_sha256: input_sha256.to_owned(),
            attempt: step.attempt,
            reserved: snapshot.reserved,
            observations: snapshot
                .observations
                .into_iter()
                .map(|value| {
                    let (turn_id, step_index, attempt_index, session_only) = match value.target {
                        UsageTarget::Turn {
                            turn_id,
                            step_index,
                            attempt_index,
                        } => (Some(turn_id), Some(step_index), Some(attempt_index), false),
                        UsageTarget::Session => (None, None, None, true),
                    };
                    Observation {
                        ordinal: value.ordinal,
                        turn_id,
                        step_index,
                        attempt_index,
                        session_only,
                        summary_ordinal: value.summary_ordinal,
                        input_tokens: value.delta.input_tokens,
                        output_tokens: value.delta.output_tokens,
                        cache_read_tokens: value.delta.cache_read_tokens,
                        cache_write_tokens: value.delta.cache_write_tokens,
                        cost_usd: value.delta.cost_usd,
                    }
                })
                .collect(),
            models: Some(snapshot.models),
            projected_models: Some(snapshot.projected_models),
        }
    }
}

#[path = "usage_attempt_checkpoint.rs"]
mod attempt_checkpoint;

#[path = "usage_native_evidence.rs"]
mod native_evidence;

/// Only the native Session owner creates a handoff, after verifying the actual stored step.
pub(crate) struct UsageHandoff {
    step: StepCtx,
    writable: Option<RunWritable>,
    native_input: Option<adam_workflow::JournalValueRef>,
    input_sha256: String,
    capture: UsageHandoffCapture,
    prior: BTreeMap<u32, Record>,
    manual_compaction: bool,
}

impl UsageHandoff {
    pub(crate) async fn open(
        workflow: &WorkflowCtx,
        step: &StepCtx,
        input: &JsonValue,
        session_id: &str,
    ) -> SessionResult<Self> {
        if workflow.run_id() != step.run_id
            || session_id != step.run_id
            || step.step_name != "turnStep"
            || step.step_id.is_empty()
            || step.step_id.len() > MAX_OWNER_BYTES
            || step.run_id.len() > MAX_OWNER_BYTES
            || !(1..=MAX_ATTEMPTS).contains(&step.attempt)
        {
            return Err(invalid());
        }
        let native = step
            .engine()
            .store()
            .get_step(&step.run_id, &step.step_id)
            .await?;
        if native.status != StepStatus::Running
            || native.attempt != step.attempt
            || native.step_name != step.step_name
            || native.input != *input
        {
            return Err(invalid());
        }
        let native_input = if crate::session::turn_step_codec::has_native_input(input) {
            let reference = crate::session::native_step_effect::open(step, input).await?;
            crate::session::native_step_effect::verify_unadmitted_prior(step, &reference).await?;
            crate::session::native_step_effect::prepare(step, &reference).await?;
            Some(reference)
        } else {
            None
        };
        let native_retry = native_input.is_some();
        let input_sha256 = input_digest(input)?;
        let writable = if native_retry {
            None
        } else {
            Some(step.bind_writable(
                &workflow.writable(Some(&format!("{NAMESPACE}.{}", step.step_id))),
            )?)
        };
        let mut handoff = Self {
            step: step.clone(),
            writable,
            native_input,
            input_sha256,
            capture: UsageHandoffCapture::new(session_id)?,
            prior: BTreeMap::new(),
            manual_compaction: is_compaction_input(input, session_id),
        };
        let records = handoff.records().await?;
        // Reserve one immutable append before a provider can incur paid usage. The production
        // owner appends at most once per attempt; uncertain results are reread, never reappended.
        if let Some(writable) = &handoff.writable
            && writable.tail_index().await? >= MAX_CHUNKS as i64 - 1
        {
            return Err(invalid());
        }
        // StepStarted is committed before the body and the engine recovers by counting those
        // starts. A crash without a complete receipt is unknown, never an empty observation.
        for attempt in 1..step.attempt {
            if native_retry {
                // The authoritative effect record proved no execution was admitted. Missing
                // usage is left absent, never synthesized into a zero-valued observation.
                if records
                    .get(&attempt)
                    .is_some_and(|record| record.reserved != 0 || !record.observations.is_empty())
                {
                    return Err(invalid());
                }
                continue;
            }
            if !records.contains_key(&attempt) {
                return Err(
                    if crate::session::turn_step_codec::has_native_input(input) {
                        SessionError::EffectOutcomeUnknown
                    } else {
                        invalid()
                    },
                );
            }
        }
        if records.contains_key(&step.attempt) {
            return Err(invalid());
        }
        handoff.prior = records;
        let prior_models = handoff
            .prior
            .values()
            .flat_map(|record| record.models.iter().flatten().cloned())
            .collect();
        let projected_models = handoff
            .prior
            .values()
            .flat_map(|record| record.projected_models.iter().flatten().cloned())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        handoff.capture = if handoff.manual_compaction {
            UsageHandoffCapture::for_compaction_step(session_id, &step.step_id, step.attempt)?
        } else {
            UsageHandoffCapture::for_step(
                session_id,
                &step.step_id,
                step.attempt,
                prior_models,
                projected_models,
            )?
        };
        handoff.capture =
            handoff
                .capture
                .with_compaction_opener(crate::session::compaction_identity::opener(
                    workflow, step, input,
                )?);
        let checkpointer = match &handoff.native_input {
            Some(input) => native_evidence::checkpointer(
                &handoff.step,
                input,
                &handoff.input_sha256,
                handoff.manual_compaction,
            ),
            None => attempt_checkpoint::checkpointer(
                &handoff.step,
                &handoff.input_sha256,
                handoff.manual_compaction,
            )?,
        };
        handoff.capture = handoff.capture.with_checkpointer(checkpointer);
        handoff.capture.checkpoint().await?;
        Ok(handoff)
    }

    /// Called only with the original journal checkpoint after open verified its native input.
    pub(crate) fn with_usage_window(
        mut self,
        window: adam_harness::turn_tag_state::SessionUsageWindow,
    ) -> Self {
        self.capture = self.capture.with_usage_window(window);
        self
    }

    pub(crate) fn capture(&self) -> &UsageHandoffCapture {
        &self.capture
    }

    /// Reads the actual sealed collector without changing paid-receipt persistence policy.
    pub(crate) async fn model_publication_source(
        &self,
        expected: &StepCtx,
    ) -> SessionResult<(BTreeMap<u32, u32>, Vec<ModelAttemptFact>)> {
        if expected.run_id != self.step.run_id
            || expected.step_id != self.step.step_id
            || expected.attempt != self.step.attempt
        {
            return Err(invalid());
        }
        self.ensure_current().await?;
        let snapshot = self.capture.snapshot();
        let mut reserved = self
            .prior
            .iter()
            .map(|(attempt, record)| (*attempt, record.reserved))
            .collect::<BTreeMap<_, _>>();
        reserved.insert(self.step.attempt, snapshot.reserved);
        let mut models = self
            .prior
            .values()
            .flat_map(|record| record.models.iter().flatten().cloned())
            .collect::<Vec<_>>();
        models.extend(snapshot.models);
        Ok((reserved, models))
    }

    /// Only the selected original checkpoint's usage slot changes; no failed history is adopted.
    pub(crate) fn adopt(&self, state: &DurableSessionState) -> SessionResult<DurableSessionState> {
        let mut durable = read_durable_session(state)?;
        if state.session_id != self.step.run_id || durable.session_id != self.step.run_id {
            return Err(invalid());
        }
        let mut usage = HarnessSession {
            session_id: durable.session_id.clone(),
            state: durable.state.clone(),
            ..Default::default()
        };
        for record in self.prior.values() {
            for observation in &record.observations {
                let previous = get_turn_usage_state(usage.state.as_ref());
                if observation.session_only {
                    let delta = observation.delta();
                    let next = accumulate_session_usage(previous.as_ref(), &delta);
                    usage =
                        mark_session_usage_reported(&set_turn_usage_state(&usage, &next), &delta);
                } else {
                    let turn_id = observation.turn_id.as_deref().ok_or_else(invalid)?;
                    let next = accumulate_turn_usage(
                        previous.as_ref(),
                        turn_id,
                        Some(&observation.delta()),
                    );
                    usage = set_turn_usage_state(&usage, &next);
                }
            }
        }
        durable.state = usage.state;
        Ok(replace_durable_session_snapshot(state, &durable))
    }

    /// Preserve known completed-body usage before the native checkpoint can fail.
    pub(crate) async fn persist_known_completion(&self) -> SessionResult<()> {
        // Manual compaction owns its version-three receipt; do not even finalize its
        // capture through this ordinary successful-body path.
        if self.manual_compaction {
            return Ok(());
        }
        let snapshot = self.capture.snapshot();
        if snapshot.reserved == 0
            || snapshot.observations.len() != snapshot.reserved as usize
            || snapshot.observations.iter().any(|observation| {
                let delta = &observation.delta;
                delta.input_tokens.is_none()
                    && delta.output_tokens.is_none()
                    && delta.cache_read_tokens.is_none()
                    && delta.cache_write_tokens.is_none()
                    && delta.cost_usd.is_none()
            })
        {
            // A live interrupted call or missing receipt remains unknown, never zero spend.
            return Ok(());
        }
        self.persist_failure().await
    }

    /// Await this before returning a failed step. An unknown append cannot grant a retry.
    pub(crate) async fn persist_failure(&self) -> SessionResult<()> {
        self.ensure_current().await?;
        let snapshot = self.capture.snapshot();
        let record = Record::from_snapshot(
            &self.step,
            &self.input_sha256,
            self.manual_compaction,
            snapshot,
        );
        self.validate(&record)?;
        if let Some(input) = &self.native_input {
            return native_evidence::persist(&self.step, input, record, true).await;
        }

        let bytes = serde_json::to_vec(&record)?;
        if bytes.len() > MAX_RECORD_BYTES {
            return Err(invalid());
        }
        let before = self.records().await?;
        if let Some(existing) = before.get(&self.step.attempt) {
            return if existing == &record {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        // A failed result can be after-commit. Verify the exact immutable record in either case;
        // do not retry the append blindly and do not turn a missing receipt into zero usage.
        let append = self
            .writable
            .as_ref()
            .ok_or_else(invalid)?
            .write(bytes)
            .await;
        if let Err(error @ adam_workflow::WorldError::ExecutionOwnershipLost) = append {
            return Err(error.into());
        }
        let after = self.records().await?;
        if after.get(&self.step.attempt) == Some(&record) {
            Ok(())
        } else {
            Err(invalid())
        }
    }

    async fn ensure_current(&self) -> SessionResult<()> {
        let native = self
            .step
            .engine()
            .store()
            .get_step(&self.step.run_id, &self.step.step_id)
            .await?;
        if native.status != StepStatus::Running
            || native.attempt != self.step.attempt
            || input_digest(&native.input)? != self.input_sha256
        {
            return Err(invalid());
        }
        Ok(())
    }

    async fn records(&self) -> SessionResult<BTreeMap<u32, Record>> {
        // Native retries consult the authoritative effect record before opening this handoff.
        // Separate schema-1 usage receipts remain readable only for legacy evaluations.
        let Some(writable) = &self.writable else {
            return Ok(BTreeMap::new());
        };
        let tail = writable.tail_index().await?;
        let count = tail
            .checked_add(1)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(invalid)?;
        if count > MAX_CHUNKS {
            return Err(invalid());
        }
        let mut result = BTreeMap::new();
        if count == 0 {
            return Ok(result);
        }
        let page = writable.read_chunks(0, count).await?;
        if page.start_index != 0 || page.chunks.len() != count {
            return Err(invalid());
        }
        for bytes in page.chunks {
            if bytes.len() > MAX_RECORD_BYTES {
                return Err(invalid());
            }
            let record: Record = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
            self.validate(&record)?;
            match result.get(&record.attempt) {
                Some(existing) if existing != &record => return Err(invalid()),
                Some(_) => {}
                None => {
                    result.insert(record.attempt, record);
                }
            }
        }
        // The runtime projects both abandoned and failed native model attempts (and never a
        // completed one), so a projected id must name a recorded Failed or Abandoned fact.
        for record in result.values() {
            for id in record.projected_models.iter().flatten() {
                if !result.values().any(|prior| {
                    prior.attempt <= record.attempt
                        && prior.models.iter().flatten().any(|model| {
                            model.attempt_id == *id
                                && matches!(
                                    model.outcome,
                                    ModelAttemptOutcome::Failed | ModelAttemptOutcome::Abandoned
                                )
                        })
                }) {
                    return Err(invalid());
                }
            }
        }
        Ok(result)
    }

    fn validate(&self, record: &Record) -> SessionResult<()> {
        if !matches!(
            record.version,
            LEGACY_VERSION | VERSION | MANUAL_COMPACTION_VERSION
        ) || record.run_id != self.step.run_id
            || record.session_id != self.step.run_id
            || record.step_id != self.step.step_id
            || record.input_sha256 != self.input_sha256
            || !(1..=self.step.attempt).contains(&record.attempt)
            || record.reserved as usize > MAX_CONTRIBUTIONS
            || record.observations.len() > record.reserved as usize
        {
            return Err(invalid());
        }
        match record.version {
            LEGACY_VERSION if record.models.is_some() || record.projected_models.is_some() => {
                return Err(invalid());
            }
            VERSION | MANUAL_COMPACTION_VERSION
                if record.models.is_none() || record.projected_models.is_none() =>
            {
                return Err(invalid());
            }
            _ => {}
        }
        if record.version == MANUAL_COMPACTION_VERSION
            && (!self.manual_compaction
                || record
                    .models
                    .as_ref()
                    .is_none_or(|models| !models.is_empty())
                || record
                    .projected_models
                    .as_ref()
                    .is_none_or(|models| !models.is_empty()))
        {
            return Err(invalid());
        }
        if let Some(models) = &record.models {
            if models.len() > record.reserved as usize
                || models
                    .iter()
                    .map(|model| &model.attempt_id)
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    != models.len()
            {
                return Err(invalid());
            }
            let mut previous = None;
            for model in models {
                if model.ordinal >= record.reserved
                    || previous.is_some_and(|old| old >= model.ordinal)
                    || model.turn_id.is_empty()
                    || model.turn_id.len() > MAX_OWNER_BYTES
                    || model.attempt_id
                        != adam_harness::usage_handoff::model_attempt_id(
                            &record.session_id,
                            &record.step_id,
                            record.attempt,
                            &model.turn_id,
                            model.step_index,
                            model.attempt_index,
                        )
                {
                    return Err(invalid());
                }
                previous = Some(model.ordinal);
            }
        }
        if let Some(projected) = &record.projected_models
            && (projected.len() > MAX_CONTRIBUTIONS * MAX_ATTEMPTS as usize
                || projected
                    .iter()
                    .any(|id| id.len() != 71 || !id.starts_with("native:"))
                || projected
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    != projected.len())
        {
            return Err(invalid());
        }
        let mut previous = None;
        for value in &record.observations {
            if value.ordinal >= record.reserved
                || previous.is_some_and(|old| old >= value.ordinal)
                || value.delta().is_empty()
                || value.cost_usd.is_some_and(|cost| !cost.is_finite())
            {
                return Err(invalid());
            }
            if value.session_only {
                if record.version != MANUAL_COMPACTION_VERSION
                    || value.turn_id.is_some()
                    || value.step_index.is_some()
                    || value.attempt_index.is_some()
                    || value.summary_ordinal != Some(value.ordinal)
                {
                    return Err(invalid());
                }
            } else if record.version == MANUAL_COMPACTION_VERSION
                || value
                    .turn_id
                    .as_ref()
                    .is_none_or(|id| id.is_empty() || id.len() > MAX_OWNER_BYTES)
                || value.step_index.is_none()
                || value.attempt_index.is_none()
            {
                return Err(invalid());
            }
            previous = Some(value.ordinal);
        }
        Ok(())
    }
}

fn is_compaction_input(input: &JsonValue, session_id: &str) -> bool {
    use crate::session::turn_step_types::TurnStepControl;
    crate::session::turn_step_codec::input_descriptor(input).is_ok_and(|journal| {
        journal.session_id == session_id
            && journal.input.is_some_and(|payload| {
                payload.control == Some(TurnStepControl::Compact)
                    && payload.delivery.is_none()
                    && payload.runtime_results.is_none()
                    && payload.receipt_evidence.is_empty()
            })
    })
}

fn input_digest(input: &JsonValue) -> SessionResult<String> {
    fn canonical(value: &JsonValue) -> JsonValue {
        match value {
            JsonValue::Object(map) => {
                let ordered: BTreeMap<_, _> = map
                    .iter()
                    .map(|(key, value)| (key.clone(), canonical(value)))
                    .collect();
                JsonValue::Object(ordered.into_iter().collect())
            }
            JsonValue::Array(values) => JsonValue::Array(values.iter().map(canonical).collect()),
            other => other.clone(),
        }
    }
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(
        &canonical(input),
    )?)))
}

#[cfg(test)]
#[path = "usage_handoff_tests.rs"]
mod tests;
