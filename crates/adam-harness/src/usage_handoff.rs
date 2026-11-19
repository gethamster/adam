//! Native usage collected across all Harness calls in one durable Session step attempt.
//!
//! This is a pending data handoff, not an accumulator or authority restored from JSON. The
//! Session owner supplies persistence; ordinary Harness calls without that scope are unchanged.
use std::future::Future;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::attempt_usage::AttemptUsage;
use crate::turn_tag_state::TokenUsageDelta;
use crate::{HarnessError, HarnessResult};

/// Bound reserved before a Model/Generate call, including calls with no observed receipt.
pub const MAX_CONTRIBUTIONS: usize = 128;
/// Native identity strings, never provider payloads, are the only variable-size fields.
pub const MAX_OWNER_BYTES: usize = 256;
/// Covers JSON's worst-case escaping of the bounded owners and all numeric dimensions.
pub const MAX_RECORD_BYTES: usize = 512 * 1024;

/// A value-only observation exported from a native collector; no constructor accepts wire data.
#[derive(Clone, Debug, PartialEq)]
pub struct ObservedUsage {
    pub ordinal: u32,
    pub turn_id: String,
    pub step_index: u64,
    pub attempt_index: u32,
    pub summary_ordinal: Option<u32>,
    pub delta: TokenUsageDelta,
}

/// A complete snapshot means the native collection settled, not that an unreported call was free.
#[derive(Clone)]
pub struct UsageSnapshot {
    pub reserved: u32,
    pub observations: Vec<ObservedUsage>,
}

#[derive(Default)]
struct Capture {
    observations: Vec<AttemptUsage>,
    snapshot: Option<UsageSnapshot>,
}

/// Opaque, native, attempt-local collection independent of per-call AppliedSession clearing.
#[derive(Clone)]
pub struct UsageHandoffCapture {
    session_id: String,
    state: Arc<Mutex<Capture>>,
}

tokio::task_local! {
    static CURRENT: UsageHandoffCapture;
}

fn unavailable() -> HarnessError {
    HarnessError::message("The native Session usage handoff cannot admit another provider call.")
}

impl UsageHandoffCapture {
    pub fn new(session_id: &str) -> HarnessResult<Self> {
        if session_id.is_empty() || session_id.len() > MAX_OWNER_BYTES {
            return Err(unavailable());
        }
        Ok(Self {
            session_id: session_id.into(),
            state: Arc::default(),
        })
    }

    /// The actual Session step owns this scope; detached observations retain only its old Arc.
    pub async fn scope<T>(&self, future: impl Future<Output = T>) -> T {
        CURRENT.scope(self.clone(), future).await
    }

    pub fn snapshot(&self) -> UsageSnapshot {
        let mut state = self.state.lock();
        if let Some(snapshot) = &state.snapshot {
            return snapshot.clone();
        }
        let snapshot = UsageSnapshot {
            reserved: state.observations.len() as u32,
            observations: state
                .observations
                .iter()
                .enumerate()
                .filter_map(|(ordinal, observation)| observation.handoff_value(ordinal as u32))
                .collect(),
        };
        state.snapshot = Some(snapshot.clone());
        snapshot
    }

    fn reserve(&self, observation: &AttemptUsage) -> HarnessResult<()> {
        let owner = observation.owner();
        let mut state = self.state.lock();
        if owner.session_id != self.session_id
            || owner.turn_id.is_empty()
            || owner.turn_id.len() > MAX_OWNER_BYTES
            || state.snapshot.is_some()
            || state.observations.len() >= MAX_CONTRIBUTIONS
        {
            return Err(unavailable());
        }
        state.observations.push(observation.clone());
        Ok(())
    }
}

pub(crate) fn reserve(observation: &AttemptUsage) -> HarnessResult<()> {
    CURRENT
        .try_with(|capture| capture.reserve(observation))
        .unwrap_or(Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attempt_usage::{AttemptUsageOwner, AttemptUsagePurpose};
    use adam_model::ModelUsage;

    fn owner() -> AttemptUsageOwner {
        AttemptUsageOwner {
            session_id: "session".into(),
            turn_id: "turn".into(),
            step_index: 1,
            attempt_index: 0,
            purpose: AttemptUsagePurpose::Model,
        }
    }

    #[tokio::test]
    async fn usage_handoff_reserves_before_admission_and_outlives_call_checkpoint_clearing() {
        let capture = UsageHandoffCapture::new("session").unwrap();
        capture
            .scope(async {
                for ordinal in 0..MAX_CONTRIBUTIONS {
                    let observation = AttemptUsage::reserve(owner()).unwrap();
                    observation.observe(
                        &ModelUsage {
                            input_tokens: ordinal as u64 + 1,
                            ..Default::default()
                        },
                        None,
                    );
                    assert!(observation.take_for_call().is_some());
                    assert!(observation.take_for_checkpoint().is_some());
                }
                assert!(AttemptUsage::reserve(owner()).is_err());
                let snapshot = capture.snapshot();
                assert_eq!(snapshot.reserved as usize, MAX_CONTRIBUTIONS);
                assert_eq!(snapshot.observations.len(), MAX_CONTRIBUTIONS);
                assert_eq!(snapshot.observations[0].delta.input_tokens, Some(1));
                assert_eq!(capture.snapshot().observations, snapshot.observations);
                assert!(AttemptUsage::reserve(owner()).is_err());
            })
            .await;
        assert!(
            AttemptUsage::reserve(owner()).is_ok(),
            "ordinary calls have no handoff policy"
        );
    }

    #[tokio::test]
    async fn usage_handoff_keeps_summary_ordinal_omission_zero_and_foreign_owner_separate() {
        let capture = UsageHandoffCapture::new("session").unwrap();
        capture
            .scope(async {
                let missing = AttemptUsage::reserve(owner()).unwrap();
                missing.observe(&ModelUsage::default(), None);
                let summary = AttemptUsage::reserve(AttemptUsageOwner {
                    purpose: AttemptUsagePurpose::CompactionSummary { ordinal: 2 },
                    ..owner()
                })
                .unwrap();
                summary.observe(
                    &ModelUsage::default(),
                    Some(
                        &serde_json::from_value(serde_json::json!({"gateway":{"cost":0.0}}))
                            .unwrap(),
                    ),
                );
                assert!(
                    AttemptUsage::reserve(AttemptUsageOwner {
                        session_id: "other".into(),
                        ..owner()
                    })
                    .is_err()
                );
                let snapshot = capture.snapshot();
                assert_eq!(snapshot.reserved, 2);
                assert_eq!(snapshot.observations.len(), 1);
                assert_eq!(snapshot.observations[0].summary_ordinal, Some(2));
                assert_eq!(snapshot.observations[0].delta.cost_usd, Some(0.0));
                assert_eq!(snapshot.observations[0].delta.input_tokens, None);
            })
            .await;
    }
}
