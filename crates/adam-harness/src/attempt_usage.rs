//! One native provider attempt's observed usage, independent of whether its answer is kept.
use std::sync::Arc;

use adam_model::ModelUsage;
use adam_protocol::JsonObject;
use parking_lot::Mutex;

use crate::turn_tag_state::{
    TokenUsageDelta, accumulate_session_usage, accumulate_turn_usage, get_turn_usage_state,
    mark_session_usage_reported, set_turn_usage_state,
};
use crate::types::HarnessSession;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum AttemptUsagePurpose {
    Model,
    CompactionSummary { ordinal: u32 },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AttemptUsageOwner {
    pub session_id: String,
    pub turn_id: String,
    pub step_index: u64,
    pub attempt_index: u32,
    pub purpose: AttemptUsagePurpose,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum UsageOwner {
    Turn(AttemptUsageOwner),
    ManualSummary { session_id: String, ordinal: u32 },
}

impl UsageOwner {
    fn session_id(&self) -> &str {
        match self {
            Self::Turn(owner) => &owner.session_id,
            Self::ManualSummary { session_id, .. } => session_id,
        }
    }
}

/// Opaque native observation installed by the owning harness, never populated from wire data.
#[doc(hidden)]
#[derive(Clone)]
pub struct AttemptUsage {
    owner: Arc<UsageOwner>,
    state: Arc<Mutex<Observation>>,
    publisher: Option<Arc<dyn crate::usage_handoff::SessionDeliveryDecisionSink>>,
    checkpointer: Option<crate::usage_handoff::UsageCheckpointHandle>,
}

#[derive(Default)]
struct Observation {
    latest: Option<TokenUsageDelta>,
    sealed: bool,
    call_taken: bool,
    applied_taken: bool,
    checkpoint_taken: bool,
    model: ModelLifecycle,
}

#[derive(Default)]
struct ModelLifecycle {
    ordinal: Option<u32>,
    model_id: Option<String>,
    start_reserved: bool,
    attempt_id: Option<String>,
    public_started: bool,
    admitted: bool,
    terminal: Option<crate::usage_handoff::ModelAttemptOutcome>,
    sealed: bool,
    instrumentation_started: bool,
}

impl AttemptUsage {
    pub(crate) fn new(owner: AttemptUsageOwner) -> Self {
        let attempt_id = (owner.purpose == AttemptUsagePurpose::Model)
            .then(|| {
                crate::usage_handoff::current_model_attempt_id(
                    &owner.session_id,
                    &owner.turn_id,
                    owner.step_index,
                    owner.attempt_index,
                )
            })
            .flatten();
        Self {
            owner: Arc::new(UsageOwner::Turn(owner)),
            state: Arc::new(Mutex::new(Observation {
                model: ModelLifecycle {
                    attempt_id,
                    ..Default::default()
                },
                ..Default::default()
            })),
            publisher: crate::usage_handoff::current_session_delivery_sink(),
            checkpointer: crate::usage_handoff::current_checkpoint_handle(),
        }
    }

    pub(crate) fn bind_native_ordinal(&self, ordinal: u32) -> crate::HarnessResult<()> {
        let mut state = self.state.lock();
        if state.model.ordinal.is_some() {
            return Err(crate::HarnessError::message(
                "The native model observation was already reserved.",
            ));
        }
        state.model.ordinal = Some(ordinal);
        Ok(())
    }

    pub(crate) fn set_model_reference(&self, model_id: &str) -> crate::HarnessResult<()> {
        let mut state = self.state.lock();
        if state
            .model
            .model_id
            .as_deref()
            .is_some_and(|old| old != model_id)
            || state.model.start_reserved
        {
            return Err(crate::HarnessError::message(
                "The native model reference changed after admission.",
            ));
        }
        state.model.model_id = Some(model_id.into());
        Ok(())
    }

    /// Reads only the source reserved by this actual native provider-admission branch.
    #[doc(hidden)]
    pub fn native_model_start_source(
        &self,
    ) -> Option<crate::usage_handoff::NativeModelStartSource> {
        let UsageOwner::Turn(owner) = self.owner.as_ref() else {
            return None;
        };
        if owner.purpose != AttemptUsagePurpose::Model {
            return None;
        }
        let state = self.state.lock();
        let model = &state.model;
        if !model.public_started || !model.start_reserved || model.sealed || state.sealed {
            return None;
        }
        Some(crate::usage_handoff::NativeModelStartSource {
            ordinal: model.ordinal?,
            attempt_id: model.attempt_id.clone()?,
            turn_id: owner.turn_id.clone(),
            step_index: owner.step_index,
            attempt_index: owner.attempt_index,
            model_id: model.model_id.clone()?,
        })
    }

    pub(crate) async fn admit_provider(&self) -> crate::HarnessResult<()> {
        if let Some(publisher) = &self.publisher {
            let native = {
                let mut state = self.state.lock();
                if state.model.attempt_id.is_some() && state.model.public_started {
                    if state.model.start_reserved || state.model.sealed {
                        return Err(crate::HarnessError::message(
                            "The native model admission could not be reserved.",
                        ));
                    }
                    state.model.start_reserved = true;
                    true
                } else {
                    false
                }
            };
            if native {
                publisher.begin_model_attempt(self).await?;
            }
        }
        self.checkpoint_usage().await?;
        self.mark_provider_admitted();
        Ok(())
    }

    pub(crate) async fn checkpoint_usage(&self) -> crate::HarnessResult<()> {
        if let Some(checkpointer) = &self.checkpointer {
            checkpointer.checkpoint().await?;
        }
        Ok(())
    }

    /// Reads a real observed terminal without sealing or consuming paid usage.
    #[doc(hidden)]
    pub fn native_model_terminal_source(&self) -> Option<crate::usage_handoff::ModelAttemptFact> {
        let UsageOwner::Turn(owner) = self.owner.as_ref() else {
            return None;
        };
        let state = self.state.lock();
        let model = &state.model;
        if owner.purpose != AttemptUsagePurpose::Model
            || !model.public_started
            || !model.admitted
            || !model.start_reserved
            || model.sealed
        {
            return None;
        }
        Some(crate::usage_handoff::ModelAttemptFact {
            ordinal: model.ordinal?,
            attempt_id: model.attempt_id.clone()?,
            turn_id: owner.turn_id.clone(),
            step_index: owner.step_index,
            attempt_index: owner.attempt_index,
            outcome: model.terminal?,
        })
    }

    pub(crate) async fn publish_terminal(&self) -> crate::HarnessResult<()> {
        if self.native_model_terminal_source().is_some()
            && let Some(publisher) = &self.publisher
        {
            publisher.end_model_attempt(self).await?;
        }
        Ok(())
    }

    pub(crate) fn mark_public_start(&self) {
        let mut state = self.state.lock();
        if !state.model.sealed {
            state.model.public_started = true;
        }
    }

    pub(crate) fn mark_provider_admitted(&self) {
        let mut state = self.state.lock();
        if !state.model.sealed {
            state.model.admitted = true;
        }
    }

    pub(crate) fn mark_model_terminal(&self, outcome: crate::usage_handoff::ModelAttemptOutcome) {
        let mut state = self.state.lock();
        if !state.model.sealed && state.model.terminal.is_none() {
            state.model.terminal = Some(outcome);
        }
    }

    pub(crate) fn model_fact(
        &self,
        ordinal: u32,
    ) -> Option<crate::usage_handoff::ModelAttemptFact> {
        let UsageOwner::Turn(owner) = self.owner.as_ref() else {
            return None;
        };
        let mut state = self.state.lock();
        let model = &mut state.model;
        model.sealed = true;
        if !model.public_started || !model.admitted {
            return None;
        }
        Some(crate::usage_handoff::ModelAttemptFact {
            ordinal,
            attempt_id: model.attempt_id.clone()?,
            turn_id: owner.turn_id.clone(),
            step_index: owner.step_index,
            attempt_index: owner.attempt_index,
            outcome: model
                .terminal
                .unwrap_or(crate::usage_handoff::ModelAttemptOutcome::Abandoned),
        })
    }

    /// Reads an actual terminal disposition without sealing or draining the paid observation.
    pub(crate) fn terminal_model_fact(
        &self,
        attempt_id: &str,
        outcome: crate::usage_handoff::ModelAttemptOutcome,
        ordinal: u32,
    ) -> Option<crate::usage_handoff::ModelAttemptFact> {
        let UsageOwner::Turn(owner) = self.owner.as_ref() else {
            return None;
        };
        let state = self.state.lock();
        let model = &state.model;
        if model.attempt_id.as_deref() != Some(attempt_id)
            || !model.public_started
            || !model.admitted
            || model.terminal != Some(outcome)
        {
            return None;
        }
        Some(crate::usage_handoff::ModelAttemptFact {
            ordinal,
            attempt_id: attempt_id.into(),
            turn_id: owner.turn_id.clone(),
            step_index: owner.step_index,
            attempt_index: owner.attempt_index,
            outcome,
        })
    }

    pub(crate) fn projected_terminal_model(&self, attempt_id: &str) -> bool {
        let state = self.state.lock();
        state.model.attempt_id.as_deref() == Some(attempt_id)
            && state.model.public_started
            && state.model.admitted
            && state.model.terminal.is_some()
    }

    /// Read-only admission guard. Accepted public StepCompleted owns the completion boundary
    /// before the harness records Completed; an observed failure/cut must never become Completed.
    pub(crate) fn terminal_projection_allowed(
        &self,
        attempt_id: &str,
        outcome: crate::usage_handoff::ModelAttemptOutcome,
    ) -> Option<bool> {
        use crate::usage_handoff::ModelAttemptOutcome;
        let state = self.state.lock();
        let model = &state.model;
        if model.attempt_id.as_deref() != Some(attempt_id) {
            return None;
        }
        let disposition_matches = match outcome {
            ModelAttemptOutcome::Completed => {
                model.terminal.is_none() || model.terminal == Some(outcome)
            }
            ModelAttemptOutcome::Failed | ModelAttemptOutcome::Abandoned => {
                model.terminal == Some(outcome)
            }
        };
        Some(model.public_started && model.admitted && disposition_matches)
    }

    pub(crate) fn cut_model_fact(
        &self,
        attempt_id: &str,
        ordinal: u32,
    ) -> Option<crate::usage_handoff::ModelAttemptFact> {
        {
            let mut state = self.state.lock();
            let model = &mut state.model;
            if model.attempt_id.as_deref() != Some(attempt_id)
                || !model.public_started
                || !model.admitted
                || model.terminal.is_some()
            {
                return None;
            }
            model.terminal = Some(crate::usage_handoff::ModelAttemptOutcome::Abandoned);
        }
        self.model_fact(ordinal)
    }

    pub(crate) fn claim_instrumentation_start(&self, attempt_id: &str) -> Option<bool> {
        let mut state = self.state.lock();
        if state.model.attempt_id.as_deref() != Some(attempt_id) {
            return None;
        }
        Some(!std::mem::replace(
            &mut state.model.instrumentation_started,
            true,
        ))
    }

    /// Reserve durable handoff capacity before any provider can report billable usage.
    pub(crate) fn reserve(owner: AttemptUsageOwner) -> crate::HarnessResult<Self> {
        let observation = Self::new(owner);
        crate::usage_handoff::reserve(&observation)?;
        Ok(observation)
    }

    pub(crate) fn handoff_value(
        &self,
        ordinal: u32,
    ) -> Option<crate::usage_handoff::ObservedUsage> {
        self.usage_value(ordinal, true)
    }

    pub(crate) fn checkpoint_value(
        &self,
        ordinal: u32,
    ) -> Option<crate::usage_handoff::ObservedUsage> {
        self.usage_value(ordinal, false)
    }

    fn usage_value(&self, ordinal: u32, seal: bool) -> Option<crate::usage_handoff::ObservedUsage> {
        let mut state = self.state.lock();
        state.sealed |= seal;
        state.latest.map(|delta| {
            let (target, summary_ordinal) = match self.owner.as_ref() {
                UsageOwner::Turn(owner) => (
                    crate::usage_handoff::UsageTarget::Turn {
                        turn_id: owner.turn_id.clone(),
                        step_index: owner.step_index,
                        attempt_index: owner.attempt_index,
                    },
                    match &owner.purpose {
                        AttemptUsagePurpose::Model => None,
                        AttemptUsagePurpose::CompactionSummary { ordinal } => Some(*ordinal),
                    },
                ),
                UsageOwner::ManualSummary { ordinal, .. } => {
                    (crate::usage_handoff::UsageTarget::Session, Some(*ordinal))
                }
            };
            crate::usage_handoff::ObservedUsage {
                ordinal,
                target,
                summary_ordinal,
                delta,
            }
        })
    }

    pub(crate) fn session_id(&self) -> &str {
        self.owner.session_id()
    }

    pub(crate) fn valid_turn_owner(&self, max_bytes: usize) -> bool {
        match self.owner.as_ref() {
            UsageOwner::Turn(owner) => {
                !owner.turn_id.is_empty() && owner.turn_id.len() <= max_bytes
            }
            UsageOwner::ManualSummary { .. } => true,
        }
    }

    pub(crate) fn is_manual_summary(&self) -> bool {
        matches!(self.owner.as_ref(), UsageOwner::ManualSummary { .. })
    }

    pub(crate) fn same_attempt(&self, other: &Self) -> bool {
        self.owner == other.owner
    }

    pub(crate) fn owned_by(&self, session_id: &str) -> bool {
        self.owner.session_id() == session_id
    }

    /// Finish reports are cumulative snapshots of this attempt, not separate billed calls.
    /// A later omitted dimension does not erase an earlier observed token group or cost.
    pub(crate) fn observe(&self, usage: &ModelUsage, metadata: Option<&JsonObject>) {
        let mut state = self.state.lock();
        if state.sealed {
            return;
        }
        let cost = adam_model::extract_gateway_cost_usd(metadata);
        let tokens = (usage != &ModelUsage::default()).then_some(usage);
        if tokens.is_none() && cost.is_none() {
            return;
        }
        let mut latest = state.latest.unwrap_or_default();
        if let Some(tokens) = tokens {
            latest.cache_read_tokens = Some(tokens.cache_read_tokens);
            latest.cache_write_tokens = Some(tokens.cache_write_tokens);
            latest.input_tokens = Some(tokens.total_input_tokens());
            latest.output_tokens = Some(tokens.output_tokens);
        }
        if let Some(cost) = cost {
            latest.cost_usd = Some(cost);
        }
        state.latest = Some(latest);
    }

    pub(crate) fn take_for_call(&self) -> Option<UsageContribution> {
        let mut state = self.state.lock();
        state.sealed = true;
        if std::mem::replace(&mut state.call_taken, true) {
            return None;
        }
        state.latest.map(|delta| UsageContribution {
            owner: self.owner.clone(),
            delta,
        })
    }

    pub(crate) fn take_for_applied(&self) -> Option<UsageContribution> {
        let mut state = self.state.lock();
        state.sealed = true;
        if std::mem::replace(&mut state.applied_taken, true) {
            return None;
        }
        state.latest.map(|delta| UsageContribution {
            owner: self.owner.clone(),
            delta,
        })
    }

    pub(crate) fn take_for_checkpoint(&self) -> Option<UsageContribution> {
        let mut state = self.state.lock();
        state.sealed = true;
        if std::mem::replace(&mut state.checkpoint_taken, true) {
            return None;
        }
        state.latest.map(|delta| UsageContribution {
            owner: self.owner.clone(),
            delta,
        })
    }
}

pub(crate) struct UsageContribution {
    owner: Arc<UsageOwner>,
    delta: TokenUsageDelta,
}

impl UsageContribution {
    /// Read-only observed dimensions; projecting a stream boundary does not consume or bill it.
    pub(crate) fn delta(&self) -> TokenUsageDelta {
        self.delta
    }

    /// Only the usage slot crosses adoption; a different session never inherits the spend.
    pub(crate) fn apply(&self, session: &HarnessSession) -> HarnessSession {
        if session.session_id != self.owner.session_id() {
            return session.clone();
        }
        let previous = get_turn_usage_state(session.state.as_ref());
        match self.owner.as_ref() {
            UsageOwner::Turn(owner) => {
                let state =
                    accumulate_turn_usage(previous.as_ref(), &owner.turn_id, Some(&self.delta));
                set_turn_usage_state(session, &state)
            }
            UsageOwner::ManualSummary { .. } => {
                let state = accumulate_session_usage(previous.as_ref(), &self.delta);
                mark_session_usage_reported(&set_turn_usage_state(session, &state), &self.delta)
            }
        }
    }
}

/// Completed raw summaries use the same once-only adoption as ordinary attempts. The owner is
/// frozen before compaction; the ordinal is the actual generate call within that preparation.
#[derive(Clone)]
pub(crate) struct SummaryUsage {
    owner: SummaryOwner,
    applied: Option<crate::applied_session::AppliedSession>,
    observations: Arc<Mutex<Vec<AttemptUsage>>>,
    next_ordinal: Arc<std::sync::atomic::AtomicU32>,
}

#[derive(Clone)]
enum SummaryOwner {
    Turn(AttemptUsageOwner),
    Session(String),
}

impl SummaryUsage {
    pub(crate) fn new(owner: AttemptUsageOwner) -> Self {
        Self::with_owner(SummaryOwner::Turn(owner))
    }

    pub(crate) fn manual(session_id: &str) -> Self {
        Self::with_owner(SummaryOwner::Session(session_id.into()))
    }

    fn with_owner(owner: SummaryOwner) -> Self {
        Self {
            owner,
            applied: crate::applied_session::current(),
            observations: Arc::default(),
            next_ordinal: Arc::default(),
        }
    }

    pub(crate) fn begin(&self) -> crate::HarnessResult<AttemptUsage> {
        let ordinal = self
            .next_ordinal
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match &self.owner {
            SummaryOwner::Turn(owner) => AttemptUsage::reserve(AttemptUsageOwner {
                purpose: AttemptUsagePurpose::CompactionSummary { ordinal },
                ..owner.clone()
            }),
            SummaryOwner::Session(session_id) => {
                let observation = AttemptUsage {
                    owner: Arc::new(UsageOwner::ManualSummary {
                        session_id: session_id.clone(),
                        ordinal,
                    }),
                    state: Arc::default(),
                    publisher: None,
                    checkpointer: crate::usage_handoff::current_checkpoint_handle(),
                };
                crate::usage_handoff::reserve(&observation)?;
                Ok(observation)
            }
        }
    }

    pub(crate) fn complete(&self, observation: AttemptUsage, result: &adam_model::GenerateResult) {
        observation.observe(&result.usage, result.provider_metadata.as_ref());
        if let Some(applied) = &self.applied {
            applied.observe_usage(observation.clone());
            applied.credit_usage();
        }
        self.observations.lock().push(observation);
    }

    pub(crate) fn apply(&self, session: &HarnessSession) -> HarnessSession {
        self.observations
            .lock()
            .iter()
            .fold(session.clone(), |session, observation| {
                observation
                    .take_for_call()
                    .map(|usage| usage.apply(&session))
                    .unwrap_or(session)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn owner() -> AttemptUsageOwner {
        AttemptUsageOwner {
            session_id: "owned-session".into(),
            turn_id: "owned-turn".into(),
            step_index: 3,
            attempt_index: 7,
            purpose: AttemptUsagePurpose::Model,
        }
    }

    #[test]
    fn latest_finish_is_one_captured_attempt_and_missing_reports_do_not_invent_spend() {
        let observation = AttemptUsage::new(owner());
        observation.observe(
            &ModelUsage {
                input_tokens: 5,
                ..Default::default()
            },
            None,
        );
        observation.observe(
            &ModelUsage {
                input_tokens: 9,
                output_tokens: 2,
                ..Default::default()
            },
            Some(&serde_json::from_value(json!({"gateway":{"cost":0.25}})).unwrap()),
        );
        observation.observe(&ModelUsage::default(), None);
        let contribution = observation.take_for_call().unwrap();
        assert_eq!(&*contribution.owner, &UsageOwner::Turn(owner()));
        assert_eq!(contribution.delta.input_tokens, Some(9));
        assert_eq!(contribution.delta.output_tokens, Some(2));
        assert_eq!(contribution.delta.cost_usd, Some(0.25));
        assert!(observation.take_for_call().is_none());
        observation.observe(
            &ModelUsage {
                input_tokens: 999,
                ..Default::default()
            },
            None,
        );
        assert_eq!(
            observation.take_for_applied().unwrap().delta.input_tokens,
            Some(9)
        );
        let absent = AttemptUsage::new(owner());
        assert!(absent.take_for_call().is_none());
        let omitted = AttemptUsage::new(owner());
        omitted.observe(&ModelUsage::default(), None);
        assert!(omitted.take_for_call().is_none());
        let cost = AttemptUsage::new(owner());
        cost.observe(
            &ModelUsage::default(),
            Some(&serde_json::from_value(json!({"gateway":{"cost":0.25}})).unwrap()),
        );
        let cost = cost.take_for_call().unwrap();
        assert_eq!(cost.delta.cost_usd, Some(0.25));
        assert_eq!(cost.delta.input_tokens, None);
    }

    #[tokio::test]
    async fn usage_only_adoption_read_fold_and_checkpoint_ack_are_scoped_and_once() {
        let ctx = adam_context::share(adam_context::ContextContainer::default());
        adam_context::scoped(ctx.clone(), async {
            crate::applied_session::enter();
            let session = HarnessSession {
                session_id: owner().session_id,
                ..Default::default()
            }
            .with_state_entry("delegated", json!({"keep":true}));
            let delegated = crate::turn_tag_state::accumulate_session_usage(
                None,
                &TokenUsageDelta {
                    input_tokens: Some(100),
                    ..Default::default()
                },
            );
            let session = set_turn_usage_state(&session, &delegated);
            crate::applied_session::record(session.clone(), None);
            let applied = crate::applied_session::current().unwrap();
            let observation = AttemptUsage::new(owner());
            applied.observe_usage(observation.clone());
            applied.observe_usage(observation.clone());
            observation.observe(
                &ModelUsage {
                    input_tokens: 9,
                    output_tokens: 2,
                    ..Default::default()
                },
                None,
            );
            let read = crate::applied_session::read(&ctx).unwrap().0;
            assert_eq!(crate::applied_session::read(&ctx).unwrap().0, read);
            let folded = observation.take_for_call().unwrap().apply(&session);
            assert_eq!(
                get_turn_usage_state(folded.state.as_ref()),
                get_turn_usage_state(read.state.as_ref())
            );
            assert_eq!(
                get_turn_usage_state(read.state.as_ref())
                    .unwrap()
                    .session
                    .input_tokens,
                109
            );
            assert_eq!(
                read.state_value("delegated"),
                session.state_value("delegated")
            );
            let merged = crate::applied_session::merge_uncheckpointed_usage(&ctx, &session);
            assert_eq!(
                get_turn_usage_state(merged.state.as_ref()),
                get_turn_usage_state(read.state.as_ref())
            );
            assert_eq!(
                crate::applied_session::merge_uncheckpointed_usage(&ctx, &merged),
                merged
            );
            crate::applied_session::checkpoint_usage(&ctx, &read);
            assert_eq!(
                crate::applied_session::merge_uncheckpointed_usage(&ctx, &read),
                read
            );
            // A detached old observation cannot credit the next invocation, even in this context.
            crate::applied_session::enter();
            crate::applied_session::record(read.clone(), None);
            observation.observe(
                &ModelUsage {
                    input_tokens: 999,
                    ..Default::default()
                },
                None,
            );
            assert_eq!(crate::applied_session::read(&ctx).unwrap().0, read);
            let other = HarnessSession {
                session_id: "another-session".into(),
                ..Default::default()
            };
            assert_eq!(
                crate::applied_session::merge_uncheckpointed_usage(&ctx, &other),
                other
            );
        })
        .await;
    }
    #[tokio::test]
    async fn completed_summaries_have_distinct_native_owners_and_once_only_cancel_adoption() {
        let ctx = adam_context::share(adam_context::ContextContainer::default());
        adam_context::scoped(ctx.clone(), async {
            crate::applied_session::enter();
            let baseline = HarnessSession {
                session_id: owner().session_id,
                ..Default::default()
            };
            crate::applied_session::record(baseline.clone(), None);
            let summaries = SummaryUsage::new(owner());
            let missing = summaries.begin().unwrap();
            drop(missing); // Failed/unfinished generate has no observable receipt.
            for n in [2, 3] {
                let observation = summaries.begin().unwrap();
                assert_ne!(*observation.owner, UsageOwner::Turn(owner()));
                summaries.complete(
                    observation,
                    &adam_model::GenerateResult {
                        usage: ModelUsage {
                            input_tokens: n,
                            output_tokens: 1,
                            ..Default::default()
                        },
                        provider_metadata: Some(
                            serde_json::from_value(json!({"gateway":{"cost":0.125}})).unwrap(),
                        ),
                        ..Default::default()
                    },
                );
            }
            let observations = summaries.observations.lock();
            assert_ne!(observations[0].owner, observations[1].owner);
            drop(observations);
            let ordinary = AttemptUsage::new(owner());
            crate::applied_session::current()
                .unwrap()
                .observe_usage(ordinary.clone());
            ordinary.observe(
                &ModelUsage {
                    input_tokens: 7,
                    ..Default::default()
                },
                None,
            );
            let summary_session = summaries.apply(&baseline);
            assert_eq!(summaries.apply(&summary_session), summary_session);
            let combined = ordinary.take_for_call().unwrap().apply(&summary_session);
            let cancelled = crate::applied_session::read(&ctx).unwrap().0;
            assert_eq!(
                get_turn_usage_state(combined.state.as_ref()),
                get_turn_usage_state(cancelled.state.as_ref())
            );
            let usage = get_turn_usage_state(cancelled.state.as_ref()).unwrap();
            assert_eq!(usage.session.input_tokens, 12);
            assert_eq!(usage.session.output_tokens, 2);
            assert_eq!(usage.session.cost_usd, 0.25);
            assert_eq!(crate::applied_session::read(&ctx).unwrap().0, cancelled);
            let merged = crate::applied_session::merge_uncheckpointed_usage(&ctx, &baseline);
            assert_eq!(
                get_turn_usage_state(merged.state.as_ref()),
                get_turn_usage_state(cancelled.state.as_ref())
            );
            crate::applied_session::checkpoint_usage(&ctx, &merged);
            assert_eq!(
                crate::applied_session::merge_uncheckpointed_usage(&ctx, &merged),
                merged
            );
        })
        .await;
    }

    #[tokio::test]
    async fn manual_summary_is_session_only_and_does_not_consume_pending_caller_usage() {
        let ctx = adam_context::share(adam_context::ContextContainer::default());
        adam_context::scoped(ctx.clone(), async {
            crate::applied_session::enter();
            let session = HarnessSession {
                session_id: "manual".into(),
                ..Default::default()
            };
            let pending = TokenUsageDelta {
                input_tokens: Some(7),
                cost_usd: Some(0.5),
                ..Default::default()
            };
            let session = set_turn_usage_state(
                &session,
                &accumulate_turn_usage(None, "real-turn", Some(&pending)),
            );
            crate::applied_session::record(session.clone(), None);
            let summaries = SummaryUsage::manual("manual");
            for _ in 0..2 {
                let observation = summaries.begin().unwrap();
                summaries.complete(
                    observation,
                    &adam_model::GenerateResult {
                        usage: ModelUsage {
                            input_tokens: 11,
                            output_tokens: 3,
                            ..Default::default()
                        },
                        provider_metadata: Some(
                            serde_json::from_value(json!({"gateway":{"cost":0.25}})).unwrap(),
                        ),
                        ..Default::default()
                    },
                );
            }
            let applied = crate::applied_session::read(&ctx).unwrap().0;
            let projected = summaries.apply(&session);
            assert_eq!(projected.state, applied.state);
            assert_eq!(summaries.apply(&projected).state, projected.state);
            let usage = get_turn_usage_state(projected.state.as_ref()).unwrap();
            assert_eq!(usage.turn_id, "real-turn");
            assert_eq!(usage.turn.input_tokens, 7);
            assert_eq!(usage.turn.cost_usd, 0.5);
            assert_eq!(usage.session.input_tokens, 29);
            assert_eq!(usage.session.output_tokens, 6);
            assert_eq!(usage.session.cost_usd, 1.0);
            let (unreported, reported) =
                crate::turn_tag_state::take_session_usage_delta(&projected);
            assert_eq!(unreported.input_tokens, 7);
            assert_eq!(unreported.output_tokens, 0);
            assert_eq!(unreported.cost_usd, Some(0.5));
            assert_eq!(
                crate::turn_tag_state::take_session_usage_delta(&reported)
                    .0
                    .input_tokens,
                0
            );
            for observation in summaries.observations.lock().iter() {
                assert!(observation.model_fact(0).is_none());
                assert!(matches!(
                    observation.handoff_value(0).unwrap().target,
                    crate::usage_handoff::UsageTarget::Session
                ));
            }
        })
        .await;
    }
}
