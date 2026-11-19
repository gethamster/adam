//! One native provider attempt's observed usage, independent of whether its answer is kept.
use std::sync::Arc;

use adam_model::ModelUsage;
use adam_protocol::JsonObject;
use parking_lot::Mutex;

use crate::turn_tag_state::{
    TokenUsageDelta, accumulate_turn_usage, get_turn_usage_state, set_turn_usage_state,
};
use crate::types::HarnessSession;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AttemptUsageOwner {
    pub session_id: String,
    pub turn_id: String,
    pub step_index: u64,
    pub attempt_index: u32,
}

/// Opaque native observation installed by the owning harness, never populated from wire data.
#[doc(hidden)]
#[derive(Clone)]
pub struct AttemptUsage {
    owner: Arc<AttemptUsageOwner>,
    state: Arc<Mutex<Observation>>,
}

#[derive(Default)]
struct Observation {
    latest: Option<TokenUsageDelta>,
    sealed: bool,
    call_taken: bool,
    applied_taken: bool,
    checkpoint_taken: bool,
}

impl AttemptUsage {
    pub(crate) fn new(owner: AttemptUsageOwner) -> Self {
        Self {
            owner: Arc::new(owner),
            state: Arc::default(),
        }
    }

    pub(crate) fn same_attempt(&self, other: &Self) -> bool {
        self.owner == other.owner
    }

    pub(crate) fn owned_by(&self, session_id: &str) -> bool {
        self.owner.session_id == session_id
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
    owner: Arc<AttemptUsageOwner>,
    delta: TokenUsageDelta,
}

impl UsageContribution {
    /// Only the usage slot crosses adoption; a different session never inherits the spend.
    pub(crate) fn apply(&self, session: &HarnessSession) -> HarnessSession {
        if session.session_id != self.owner.session_id {
            return session.clone();
        }
        let state = accumulate_turn_usage(
            get_turn_usage_state(session.state.as_ref()).as_ref(),
            &self.owner.turn_id,
            Some(&self.delta),
        );
        set_turn_usage_state(session, &state)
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
        assert_eq!(&*contribution.owner, &owner());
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
}
