//! The [`adam_harness::types::HarnessInstrumentation`] adapter over one step scope.
//!
//! eve's harness reads `InstrumentationStepScope` structurally; adam's takes a trait object, so
//! this module is the thin bridge between the two. Every method maps one-to-one onto the scope
//! member of the same name in `instrumentation/runtime.ts`.

use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_harness::error::HarnessError;
use adam_harness::error::HarnessResult;
use adam_harness::input_request_resolution::ResolvedInputBatch;
use adam_harness::types::{
    AttemptScope, HarnessInstrumentation, PrepareAttemptInput, PreparePreambleInput,
    RuntimeContextInput, StartChannelDeliveriesInput,
};
use adam_instrumentation::channel_delivery::{ChannelDeliveryMetadata, ChannelDeliveryPayload};
use adam_instrumentation::lifecycle::{InstrumentationAttemptScope, InstrumentationInputResponse};
use adam_protocol::JsonObject;
use adam_protocol::message::RuntimeTraceContext;
use adam_protocol::session::{ChannelDeliveryMetadataEntry, DeliverPayload};

use crate::runtime::{ActiveAttempt, InstrumentationStepScope};

/// One harness step's instrumentation, as the harness config takes it.
pub struct HarnessStepInstrumentation {
    scope: Arc<InstrumentationStepScope>,
}

impl HarnessStepInstrumentation {
    pub fn new(scope: Arc<InstrumentationStepScope>) -> Self {
        Self { scope }
    }
    pub fn scope(&self) -> &Arc<InstrumentationStepScope> {
        &self.scope
    }
}

impl HarnessInstrumentation for HarnessStepInstrumentation {
    fn record_error(&self, error: &HarnessError) {
        self.scope.record_error_on_turn_span(&error.to_string());
    }

    fn set_turn_id(&self, turn_id: &str) {
        self.scope.set_turn_id_attribute(turn_id);
    }

    fn prepare_preamble(
        &self,
        input: PreparePreambleInput,
    ) -> BoxFuture<'_, HarnessResult<Option<RuntimeTraceContext>>> {
        Box::pin(async move {
            let turn_id = (!input.turn_id.is_empty()).then(|| input.turn_id.clone());
            let prepared = self
                .scope
                .execution
                .prepare_preamble(
                    input.sequence,
                    input.session_started,
                    turn_id,
                    self.scope.trace_context(),
                )
                .await;
            Ok(prepared)
        })
    }

    fn start_channel_deliveries(
        &self,
        input: StartChannelDeliveriesInput,
    ) -> BoxFuture<'_, HarnessResult<()>> {
        Box::pin(async move {
            let deliveries = channel_delivery_metadata_for(&input.delivery);
            if !deliveries.is_empty() {
                self.scope
                    .execution
                    .start_channel_deliveries(&input.turn_id, input.sequence, &deliveries)
                    .await;
            }
            Ok(())
        })
    }

    fn publish_input_resolutions(
        &self,
        batch: &ResolvedInputBatch,
        session_id: &str,
    ) -> BoxFuture<'_, HarnessResult<()>> {
        let batch = batch.clone();
        let session_id = session_id.to_string();
        Box::pin(async move {
            crate::native_events::publish_input_resolutions(
                self.scope.hooks(),
                &batch,
                &session_id,
            )
            .await;
            Ok(())
        })
    }

    fn prepare_attempt(&self, input: PrepareAttemptInput) -> Option<Arc<dyn AttemptScope>> {
        let scope =
            self.scope
                .build_attempt_scope(&input.turn_id, input.step_index, input.attempt_index);
        self.scope.set_active_attempt(Some(ActiveAttempt {
            scope: scope.clone(),
            runtime_context: input.runtime_context.clone(),
        }));
        Some(Arc::new(PreparedAttempt {
            step: self.scope.clone(),
            scope,
            telemetry: self.scope.telemetry(&input.runtime_context),
        }))
    }

    fn captures_model_input(&self) -> bool {
        self.scope.captures_model_input()
    }

    fn resolve_runtime_context(
        &self,
        input: &RuntimeContextInput,
    ) -> Result<JsonObject, adam_definitions::BoxError> {
        Ok(self.scope.resolve_runtime_context(
            &input.emission_state,
            &input.session_id,
            input.model_input.as_ref(),
        ))
    }
}

/// One prepared model-call attempt (`PreparedInstrumentationAttempt`).
struct PreparedAttempt {
    step: Arc<InstrumentationStepScope>,
    scope: InstrumentationAttemptScope,
    telemetry: Option<JsonObject>,
}

impl AttemptScope for PreparedAttempt {
    fn start<'a>(&'a self, model_id: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            // Direct Harness users retain the legacy event-wrapper start projection.
            if adam_harness::usage_handoff::claim_native_model_start(&self.scope.attempt_id)
                != Some(true)
            {
                return;
            }
            self.step
                .publish_native_attempt_start(&self.scope, model_id)
                .await;
        })
    }
    fn abandon(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(fact) =
                adam_harness::usage_handoff::cut_native_model_attempt(&self.scope.attempt_id)
            else {
                return;
            };
            self.step.publish_abandoned_model(&fact).await;
            self.step.set_active_attempt(None);
        })
    }

    fn complete(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.step
                .publish_native_model_failed(&self.scope, None)
                .await;
            self.step.publish_attempt_completed(&self.scope).await;
            self.step.set_active_attempt(None);
        })
    }

    fn fail(&self, error: &HarnessError) -> BoxFuture<'_, ()> {
        let projected = serde_json::json!({
            "name": "Error",
            "message": error.to_string(),
        });
        Box::pin(async move {
            self.step
                .publish_native_model_failed(&self.scope, Some(projected.clone()))
                .await;
            self.step
                .publish_attempt_failed(&self.scope, Some(projected))
                .await;
            self.step.set_active_attempt(None);
        })
    }

    fn telemetry(&self) -> Option<JsonObject> {
        self.telemetry.clone()
    }
}

/// Projects a raw delivery's `deliveryMetadata` onto the channel-agnostic shape
/// [`ExecutionInstrumentation::start_channel_deliveries`] takes (`instrumentChannelDelivery`'s own
/// per-metadata-item mapping, moved to this bridge since `adam-instrumentation` must not depend on
/// the channel tier's `DeliverHookPayload`/`DeliverPayload`).
fn channel_delivery_metadata_for(
    delivery: &adam_protocol::session::DeliverHookPayload,
) -> Vec<ChannelDeliveryMetadata> {
    let Some(entries) = &delivery.delivery_metadata else {
        return Vec::new();
    };
    entries
        .iter()
        .map(
            |entry: &ChannelDeliveryMetadataEntry| ChannelDeliveryMetadata {
                delivery_id: entry.metadata.delivery_id.clone(),
                channel_kind: entry.metadata.channel_kind.clone(),
                channel_name: entry.metadata.channel_name.clone(),
                request_id: entry.metadata.request_id.clone(),
                request_trace_context: entry
                    .metadata
                    .request_trace_context
                    .as_ref()
                    .map(crate::runtime::session_trace_to_instrumentation),
                payload: delivery
                    .payloads
                    .get(entry.payload_index as usize)
                    .map(channel_delivery_payload_of),
            },
        )
        .collect()
}

fn channel_delivery_payload_of(payload: &DeliverPayload) -> ChannelDeliveryPayload {
    ChannelDeliveryPayload {
        context: payload.context.clone(),
        message: payload
            .message
            .as_ref()
            .map(|message| serde_json::to_value(message).expect("UserContent serializes")),
        output_schema: payload.output_schema.clone().map(serde_json::Value::Object),
        input_responses: payload.input_responses.as_ref().map(|responses| {
            responses
                .iter()
                .map(|response| InstrumentationInputResponse {
                    option_id: response.option_id.clone(),
                    text: response.text.clone(),
                })
                .collect()
        }),
    }
}
