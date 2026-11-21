//! Batches provider-managed calls that arrive in one streamed model response
//! (`harness/stream-actions.ts`).

use adam_protocol::{ActionsRequestedData, StreamEventBody};
use indexmap::IndexMap;
use std::sync::Arc;

use crate::action_presentation::{RuntimeActionRequestProjection, collect_action_presentation};
use crate::emission::AttemptCalls;
use crate::emission_state::HarnessEmissionState;
use crate::error::HarnessResult;
use crate::ordered_stream_emitter::OrderedStreamEmitter;
use crate::types::HarnessEmitFn;
use crate::usage_handoff::{
    ProviderCallDescriptor, ProviderCallSource, SessionDeliveryDecisionSink,
};

/// Pending provider calls flushed as one `actions.requested` before their first result.
pub struct ProviderStreamActionBatch {
    emit: HarnessEmitFn,
    sequence: u64,
    step_index: u64,
    turn_id: String,
    pending: IndexMap<String, RuntimeActionRequestProjection>,
    cancelled: bool,
    native: Option<Arc<dyn SessionDeliveryDecisionSink>>,
    emitter: Option<Arc<OrderedStreamEmitter>>,
    descriptors: IndexMap<String, ProviderCallDescriptor>,
    attempt_calls: Option<AttemptCalls>,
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
            native: None,
            emitter: None,
            descriptors: IndexMap::new(),
            attempt_calls: None,
        }
    }

    pub(crate) fn with_native_publication(
        emit: HarnessEmitFn,
        state: &HarnessEmissionState,
        emitter: Arc<OrderedStreamEmitter>,
        native: Option<Arc<dyn SessionDeliveryDecisionSink>>,
        attempt_calls: Option<AttemptCalls>,
    ) -> Self {
        let mut batch = Self::new(emit, state);
        batch.native = native.filter(|sink| sink.provider_call_owner().is_some());
        batch.emitter = Some(emitter);
        batch.attempt_calls = attempt_calls;
        batch
    }

    pub fn observe(&mut self, action: RuntimeActionRequestProjection) -> HarnessResult<()> {
        if self.cancelled {
            return Ok(());
        }
        let id = action.action.call_id().to_string();
        if let Some(native) = &self.native {
            let descriptor = native.mint_provider_call(ProviderCallSource {
                request: action.action.clone(),
                sequence: self.sequence,
                step_index: self.step_index,
                turn_id: self.turn_id.clone(),
            })?;
            if let Some(calls) = &self.attempt_calls {
                calls.track_provider(descriptor.clone());
            }
            self.descriptors.insert(id.clone(), descriptor);
        }
        self.pending.insert(id, action);
        Ok(())
    }

    pub(crate) fn native_sink(&self) -> Option<&Arc<dyn SessionDeliveryDecisionSink>> {
        self.native.as_ref()
    }

    pub(crate) fn descriptor(&self, call_id: &str) -> Option<&ProviderCallDescriptor> {
        self.descriptors.get(call_id)
    }

    pub(crate) async fn emit_result(
        &self,
        descriptor: ProviderCallDescriptor,
        event: StreamEventBody,
    ) -> HarnessResult<()> {
        let emitter = self.emitter.as_ref().ok_or_else(|| {
            crate::HarnessError::message("Native provider-call publication is unavailable.")
        })?;
        emitter
            .emit_provider_call(vec![descriptor], event, None)
            .await
    }

    /// Emits the pending batch, if any. eve defers this to a macrotask so calls streamed in
    /// one tick batch together; adam's consumer flushes at every ordering barrier instead.
    pub async fn flush(&mut self) -> HarnessResult<()> {
        if self.cancelled || self.pending.is_empty() {
            return Ok(());
        }
        let projections: Vec<RuntimeActionRequestProjection> =
            std::mem::take(&mut self.pending).into_values().collect();
        let event = StreamEventBody::ActionsRequested(ActionsRequestedData {
            actions: projections.iter().map(|p| p.action.clone()).collect(),
            presentation: collect_action_presentation(&projections),
            sequence: self.sequence,
            step_index: self.step_index,
            turn_id: self.turn_id.clone(),
        });
        if self.native.is_some() {
            let calls = projections
                .iter()
                .map(|p| {
                    self.descriptors
                        .get(p.action.call_id())
                        .cloned()
                        .ok_or_else(|| {
                            crate::HarnessError::message(
                                "Provider introduction lost its native source descriptor.",
                            )
                        })
                })
                .collect::<HarnessResult<Vec<_>>>()?;
            self.emitter
                .as_ref()
                .ok_or_else(|| {
                    crate::HarnessError::message("Native provider-call publication is unavailable.")
                })?
                .emit_provider_call(calls, event, None)
                .await
        } else {
            (self.emit)(event, None).await
        }
    }

    pub fn cancel(&mut self) {
        self.cancelled = true;
        self.pending.clear();
    }
}
