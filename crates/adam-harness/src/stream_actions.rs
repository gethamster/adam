//! Batches provider-managed calls that arrive in one streamed model response
//! (`harness/stream-actions.ts`).

use adam_protocol::{ActionsRequestedData, StreamEventBody};
use indexmap::IndexMap;

use crate::action_presentation::{RuntimeActionRequestProjection, collect_action_presentation};
use crate::emission_state::HarnessEmissionState;
use crate::error::HarnessResult;
use crate::types::HarnessEmitFn;

/// Pending provider calls flushed as one `actions.requested` before their first result.
pub struct ProviderStreamActionBatch {
    emit: HarnessEmitFn,
    sequence: u64,
    step_index: u64,
    turn_id: String,
    pending: IndexMap<String, RuntimeActionRequestProjection>,
    cancelled: bool,
}

impl ProviderStreamActionBatch {
    pub fn new(emit: HarnessEmitFn, state: &HarnessEmissionState) -> Self {
        Self {
            emit,
            sequence: state.sequence,
            step_index: state.step_index,
            turn_id: state.turn_id.clone(),
            pending: IndexMap::new(),
            cancelled: false,
        }
    }

    pub fn observe(&mut self, action: RuntimeActionRequestProjection) {
        if self.cancelled {
            return;
        }
        self.pending
            .insert(action.action.call_id().to_string(), action);
    }

    /// Emits the pending batch, if any. eve defers this to a macrotask so calls streamed in
    /// one tick batch together; adam's consumer flushes at every ordering barrier instead.
    pub async fn flush(&mut self) -> HarnessResult<()> {
        if self.cancelled || self.pending.is_empty() {
            return Ok(());
        }
        let projections: Vec<RuntimeActionRequestProjection> =
            std::mem::take(&mut self.pending).into_values().collect();
        (self.emit)(
            StreamEventBody::ActionsRequested(ActionsRequestedData {
                actions: projections.iter().map(|p| p.action.clone()).collect(),
                presentation: collect_action_presentation(&projections),
                sequence: self.sequence,
                step_index: self.step_index,
                turn_id: self.turn_id.clone(),
            }),
            None,
        )
        .await
    }

    pub fn cancel(&mut self) {
        self.cancelled = true;
        self.pending.clear();
    }
}
