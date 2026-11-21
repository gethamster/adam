//! Source-checked private publication state. Serialized selectors are never capabilities.
use crate::error::{SessionError, SessionResult};
use adam_protocol::JsonValue;
use adam_workflow::store::{
    PUBLICATION_RECEIPTS_STREAM, SessionJournalRecord, SessionTerminalState,
};
use adam_workflow::{Event, EventData, SharedStore, Step, StepStatus};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryOrigin {
    pub event_id: String,
    pub payload_index: usize,
    /// Position in the selected payload vector, retained explicitly across coalescing.
    pub selected_index: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub response_indices: Vec<Option<usize>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceBinding {
    pub schema: u32,
    pub run_id: String,
    pub publisher_step_id: String,
    pub original_input: JsonValue,
    pub completed: Vec<adam_workflow::store::SessionCompletedSource>,
    pub detail: SourceDetail,
}

pub(crate) struct DeliveryState {
    pub terminal: SessionTerminalState,
    pub records: Vec<SessionJournalRecord>,
    pub events: Vec<Event>,
    pub steps: Vec<Step>,
}

pub(crate) fn invalid() -> SessionError {
    SessionError::message("The native Session delivery publication could not be verified.")
}

impl DeliveryState {
    pub(crate) async fn load(store: &SharedStore, run_id: &str) -> SessionResult<Option<Self>> {
        let info = store
            .stream_info(run_id, PUBLICATION_RECEIPTS_STREAM)
            .await?;
        if info.tail_index < 0 {
            return Ok(None);
        }
        let mut records = Vec::new();
        let end = u64::try_from(info.tail_index + 1).map_err(|_| invalid())?;
        let mut next = 0;
        while next < end {
            let page = store
                .stream_chunks(
                    run_id,
                    PUBLICATION_RECEIPTS_STREAM,
                    next,
                    (end - next).min(128) as usize,
                )
                .await?;
            if page.start_index != next || page.chunks.is_empty() {
                return Err(invalid());
            }
            for bytes in page.chunks {
                let record = SessionJournalRecord::decode(&bytes, next)?;
                for (append, range) in record.appends().iter().zip(record.ranges()) {
                    let actual = store
                        .stream_chunks(
                            run_id,
                            &range.name,
                            range.first_index,
                            range.chunk_count as usize,
                        )
                        .await?;
                    if actual.start_index != range.first_index
                        || actual.chunks.len() != append.chunks.len()
                        || actual
                            .chunks
                            .iter()
                            .zip(&append.chunks)
                            .any(|(actual, expected)| actual.as_ref() != expected.as_slice())
                    {
                        return Err(invalid());
                    }
                }
                records.push(record);
                next += 1;
                if next > end {
                    return Err(invalid());
                }
            }
        }
        let events = adam_workflow::store::load_all_events(store.as_ref(), run_id).await?;
        let steps = store.list_steps(run_id).await?;
        Self::from_fresh_state(run_id, records, events, steps)
    }

    fn from_fresh_state(
        run_id: &str,
        records: Vec<SessionJournalRecord>,
        events: Vec<Event>,
        steps: Vec<Step>,
    ) -> SessionResult<Option<Self>> {
        let Some(terminal) = SessionTerminalState::fold(run_id, &records, &events, &steps)? else {
            return Err(invalid());
        };
        for record in &records {
            if let SessionJournalRecord::Publication(record) = record {
                let binding: SourceBinding =
                    serde_json::from_slice(&record.binding).map_err(|_| invalid())?;
                if binding.schema != 1
                    || binding.run_id != run_id
                    || binding.publisher_step_id != record.key.step_id
                {
                    return Err(invalid());
                }
                let native = steps
                    .iter()
                    .find(|step| step.step_id == binding.publisher_step_id && step.run_id == run_id)
                    .ok_or_else(invalid)?;
                if native.input != binding.original_input {
                    return Err(invalid());
                }
                if let SourceDetail::Normalized { event, .. } = &binding.detail {
                    let expected = adam_protocol::encode_message_stream_event(event);
                    if !record.appends.iter().any(|append| {
                        append.name == "default"
                            && append.chunks.len() == 1
                            && append.chunks[0].as_slice() == expected.as_ref()
                    }) {
                        return Err(invalid());
                    }
                }

                for completed in &binding.completed {
                    verify_completed(run_id, completed, &steps, &events)?;
                }
                let transition: adam_workflow::store::SessionPublicationTransition =
                    serde_json::from_slice(&record.transition).map_err(|_| invalid())?;
                if transition.source != serde_json::to_value(&binding)? {
                    return Err(invalid());
                }
            }
        }
        Ok(Some(Self {
            terminal,
            records,
            events,
            steps,
        }))
    }

    pub(crate) fn origin_ids(&self, origins: &[DeliveryOrigin]) -> SessionResult<Vec<String>> {
        let mut ids = Vec::new();
        for origin in origins {
            let event = self
                .events
                .iter()
                .find(|event| {
                    event.event_id == origin.event_id
                        && event.run_id == self.terminal.session_run_id
                })
                .ok_or_else(invalid)?;
            if !matches!(
                event.data,
                EventData::RunCreated { .. } | EventData::HookReceived { .. }
            ) {
                return Err(invalid());
            }
            let delivery = self
                .terminal
                .deliveries
                .iter()
                .find(|delivery| {
                    delivery.sources.iter().any(|source| match source {
                        adam_workflow::store::SessionNativeSource::Initial {
                            event_id,
                            payload_ordinal,
                        }
                        | adam_workflow::store::SessionNativeSource::Inbox {
                            event_id,
                            payload_ordinal,
                            ..
                        } => {
                            event_id == &origin.event_id && *payload_ordinal == origin.payload_index
                        }
                    })
                })
                .ok_or_else(invalid)?;
            if !ids.contains(&delivery.delivery_id) {
                ids.push(delivery.delivery_id.clone());
            }
        }
        Ok(ids)
    }
}

pub(crate) fn verify_completed(
    run_id: &str,
    source: &adam_workflow::store::SessionCompletedSource,
    steps: &[Step],
    events: &[Event],
) -> SessionResult<()> {
    let step = steps
        .iter()
        .find(|step| step.run_id == run_id && step.step_id == source.step_id)
        .ok_or_else(invalid)?;
    let matches_output = match &step.output {
        Some(output) => output == &source.output,
        None => source.output.is_null(),
    };
    if step.status != StepStatus::Completed || step.input != source.input || !matches_output
        || !events.iter().any(|event| event.run_id == run_id && event.correlation_id.as_deref() == Some(source.step_id.as_str()) && matches!(&event.data, EventData::StepCompleted { result, .. } if result == &source.output)) {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn projection_item(
    payload: &JsonValue,
    initial: bool,
    ordinal: usize,
) -> SessionResult<adam_workflow::SessionProjectionItem> {
    use adam_workflow::{SessionProjectionItem, SessionProjectionKind, SessionProjectionPrincipal};
    let context = payload.get("serializedContext");
    let auth = if initial {
        context.and_then(|context| context.get("eve.auth"))
    } else {
        payload.get("auth")
    }
    .filter(|auth| !auth.is_null());
    let principal = auth
        .map(|auth| -> SessionResult<_> {
            let auth: adam_protocol::SessionAuthContext = serde_json::from_value(auth.clone())?;
            Ok(SessionProjectionPrincipal {
                id: auth.principal_id,
                principal_type: auth.principal_type,
                issuer: auth.issuer,
            })
        })
        .transpose()?;
    let kind = payload
        .get("kind")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let body = if initial {
        payload.get("input")
    } else if kind == "deliver" {
        payload
            .get("payloads")
            .and_then(JsonValue::as_array)
            .and_then(|entries| entries.get(ordinal))
    } else {
        payload.get("payload")
    };
    let metadata = if initial {
        context.and_then(|context| context.get("eve.channelDelivery"))
    } else if kind == "deliver" {
        payload
            .get("deliveryMetadata")
            .and_then(JsonValue::as_array)
            .and_then(|entries| {
                entries.iter().find(|entry| {
                    entry.get("payloadIndex").and_then(JsonValue::as_u64) == Some(ordinal as u64)
                })
            })
            .and_then(|entry| entry.get("metadata").or(Some(entry)))
    } else {
        payload.get("delivery")
    };
    let kind = match kind {
        "cancel" => SessionProjectionKind::Cancel,
        "clear" => SessionProjectionKind::Clear,
        "compact" => SessionProjectionKind::Compact,
        "reset" | "end" => SessionProjectionKind::End,
        _ => {
            if body
                .and_then(|body| body.get("inputResponses"))
                .and_then(JsonValue::as_array)
                .is_some_and(|entries| !entries.is_empty())
            {
                SessionProjectionKind::Respond
            } else {
                SessionProjectionKind::Send
            }
        }
    };
    Ok(SessionProjectionItem {
        payload_ordinal: ordinal,
        delivery_id: metadata
            .and_then(|metadata| metadata.get("deliveryId"))
            .and_then(JsonValue::as_str)
            .map(str::to_owned),
        kind,
        principal,
        channel: metadata
            .and_then(|metadata| metadata.get("channelKind"))
            .and_then(JsonValue::as_str)
            .map(str::to_owned),
    })
}

pub(crate) fn ingress_projection(
    payload: &JsonValue,
) -> SessionResult<adam_workflow::SessionIngressProjection> {
    let count = if payload.get("kind").and_then(JsonValue::as_str) == Some("deliver") {
        payload
            .get("payloads")
            .and_then(JsonValue::as_array)
            .map_or(0, Vec::len)
    } else {
        1
    };
    Ok(adam_workflow::SessionIngressProjection {
        original_payload: payload.clone(),
        deliveries: (0..count)
            .map(|ordinal| projection_item(payload, false, ordinal))
            .collect::<SessionResult<_>>()?,
    })
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum SourceDetail {
    Transition,
    Normalized {
        event: Box<adam_protocol::StreamEvent>,
        owner_turn: Option<String>,
    },
    Maintenance {
        decision: adam_harness::usage_handoff::SessionMaintenanceDecision,
    },
    SkippedCarriers {
        origins: Vec<DeliveryOrigin>,
        reason: String,
    },
    Decisions {
        decisions: Vec<adam_harness::usage_handoff::SessionDeliveryDecision>,
    },
}

pub(crate) fn route_origins(
    origins: &[DeliveryOrigin],
    indices: Option<&[crate::child_session_runtime::RoutedPayloadIndices]>,
) -> SessionResult<Vec<DeliveryOrigin>> {
    if origins.is_empty() {
        return Ok(Vec::new());
    }
    let indices = indices.ok_or_else(invalid)?;
    indices
        .iter()
        .enumerate()
        .map(|(selected_index, index)| {
            let Some(prior) = origins
                .iter()
                .find(|origin| origin.selected_index == index.payload_index)
            else {
                return Err(invalid());
            };
            let response_indices = index
                .response_indices
                .iter()
                .map(|index| match index {
                    Some(index) => prior
                        .response_indices
                        .get(*index)
                        .copied()
                        .ok_or_else(invalid),
                    None => Ok(None),
                })
                .collect::<SessionResult<Vec<_>>>()?;
            Ok(DeliveryOrigin {
                event_id: prior.event_id.clone(),
                payload_index: prior.payload_index,
                selected_index,
                response_indices,
            })
        })
        .collect()
}

#[cfg(test)]
mod coordinate_tests {
    use super::*;
    use crate::child_session_runtime::RoutedPayloadIndices;
    #[test]
    fn routing_retains_original_carriers_without_content_identity() {
        let origins = vec![
            DeliveryOrigin {
                event_id: "native-a".into(),
                payload_index: 3,
                selected_index: 0,
                response_indices: vec![Some(2), Some(0)],
            },
            DeliveryOrigin {
                event_id: "native-b".into(),
                payload_index: 7,
                selected_index: 1,
                response_indices: vec![Some(4)],
            },
        ];
        let mapped = route_origins(
            &origins,
            Some(&[
                RoutedPayloadIndices {
                    payload_index: 1,
                    response_indices: vec![Some(0)],
                },
                RoutedPayloadIndices {
                    payload_index: 0,
                    response_indices: vec![Some(1)],
                },
            ]),
        )
        .unwrap();
        assert_eq!(
            mapped[0],
            DeliveryOrigin {
                event_id: "native-b".into(),
                payload_index: 7,
                selected_index: 0,
                response_indices: vec![Some(4)]
            }
        );
        assert_eq!(
            mapped[1],
            DeliveryOrigin {
                event_id: "native-a".into(),
                payload_index: 3,
                selected_index: 1,
                response_indices: vec![Some(0)]
            }
        );
        assert!(route_origins(&origins, None).is_err());
        assert!(
            route_origins(
                &origins,
                Some(&[RoutedPayloadIndices {
                    payload_index: 0,
                    response_indices: vec![Some(9)]
                }])
            )
            .is_err()
        );
    }
}

impl adam_harness::usage_handoff::SessionDeliveryDecisionSink
    for super::delivery_publication::DeliveryCapture
{
    fn ensure_publication_live(&self) -> adam_harness::HarnessResult<()> {
        self.ensure_live()
            .map_err(|error| self.harness_failure(error))
    }
    fn publish_normalized<'a>(
        &'a self,
        event: &'a adam_protocol::StreamEvent,
        bytes: bytes::Bytes,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<Option<u64>>> {
        Box::pin(futures::FutureExt::map(
            self.publish_normalized(event, bytes),
            move |result| {
                result
                    .map(Some)
                    .map_err(|error| self.harness_failure(error))
            },
        ))
    }
    fn record_skipped_delivery(
        &self,
        source_event_id: &str,
        payload_index: usize,
    ) -> adam_harness::HarnessResult<()> {
        let origin = DeliveryOrigin {
            event_id: source_event_id.into(),
            payload_index,
            selected_index: 0,
            response_indices: Vec::new(),
        };
        self.0
            .state
            .origin_ids(std::slice::from_ref(&origin))
            .map_err(|_| {
                adam_harness::HarnessError::message(
                    "The skipped delivery has no actual native source.",
                )
            })?;
        self.skipped(origin);
        Ok(())
    }
    fn record_maintenance(
        &self,
        decision: adam_harness::usage_handoff::SessionMaintenanceDecision,
    ) -> adam_harness::HarnessResult<()> {
        let actual = self
            .0
            .input
            .get("input")
            .and_then(|input| input.get("control"))
            .and_then(JsonValue::as_str);
        let expected = match decision.kind {
            adam_harness::usage_handoff::SessionMaintenanceKind::Clear => "clear",
            adam_harness::usage_handoff::SessionMaintenanceKind::Compact => "compact",
        };
        if actual != Some(expected) {
            return Err(adam_harness::HarnessError::message(
                "Native maintenance observation has a different source control.",
            ));
        }
        let mut current = self.0.maintenance.lock();
        if current.as_ref().is_some_and(|prior| prior != &decision) {
            return Err(adam_harness::HarnessError::message(
                "Native maintenance outcome changed.",
            ));
        }
        *current = Some(decision);
        Ok(())
    }
    fn record(
        &self,
        input: &adam_protocol::StepInput,
        decision: adam_harness::usage_handoff::SessionDeliveryDecision,
    ) -> adam_harness::HarnessResult<()> {
        let Some(selector) = decision.selector.as_ref() else {
            return Ok(());
        };
        let selected = match &decision.carrier {
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::PlainResponse {
                index,
            } => input
                .session_delivery_carriers
                .as_ref()
                .and_then(|carriers| carriers.plain_responses.get(*index))
                .and_then(Option::as_ref),
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::AttributedResponse {
                index,
            } => input
                .session_delivery_carriers
                .as_ref()
                .and_then(|carriers| carriers.attributed_responses.get(*index))
                .and_then(Option::as_ref),
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::Message => input
                .session_delivery_carriers
                .as_ref()
                .and_then(|carriers| carriers.message.as_ref()),
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::ApprovalCandidate {
                ..
            } => Some(selector),
        };
        if selected != Some(selector) {
            return Err(adam_harness::HarnessError::message(
                "The selected delivery carrier changed.",
            ));
        }
        let origins = vec![super::delivery_state::DeliveryOrigin {
            event_id: selector.source_event_id.clone(),
            payload_index: selector.payload_index,
            selected_index: 0,
            response_indices: Vec::new(),
        }];
        self.0.state.origin_ids(&origins).map_err(|_| {
            adam_harness::HarnessError::message(
                "Native delivery selector has no registered source.",
            )
        })?;
        let event = self
            .0
            .state
            .events
            .iter()
            .find(|event| event.event_id == selector.source_event_id)
            .ok_or_else(|| {
                adam_harness::HarnessError::message("Native delivery source is unavailable.")
            })?;
        let body = match &event.data {
            adam_workflow::EventData::RunCreated { input, .. } => input.get("input"),
            adam_workflow::EventData::HookReceived { payload, .. } => {
                if payload.get("kind").and_then(JsonValue::as_str) == Some("deliver") {
                    payload
                        .get("payloads")
                        .and_then(JsonValue::as_array)
                        .and_then(|payloads| payloads.get(selector.payload_index))
                } else if selector.payload_index == 0 {
                    payload.get("payload")
                } else {
                    None
                }
            }
            _ => None,
        }
        .ok_or_else(|| {
            adam_harness::HarnessError::message("Native payload ordinal is unavailable.")
        })?;
        let exists = match selector.kind {
            adam_protocol::SessionDeliveryCarrierKind::Message => {
                selector.response_index.is_none()
                    && body
                        .get("message")
                        .is_some_and(|message| !message.is_null())
            }
            adam_protocol::SessionDeliveryCarrierKind::InputResponse => {
                selector.response_index.is_some_and(|index| {
                    body.get("inputResponses")
                        .and_then(JsonValue::as_array)
                        .and_then(|responses| responses.get(index))
                        .is_some()
                })
            }
        };
        if !exists {
            return Err(adam_harness::HarnessError::message(
                "Native carrier ordinal is unavailable.",
            ));
        }
        if selector.kind == adam_protocol::SessionDeliveryCarrierKind::InputResponse {
            let native_response = selector
                .response_index
                .and_then(|index| {
                    body.get("inputResponses")
                        .and_then(JsonValue::as_array)
                        .and_then(|responses| responses.get(index))
                })
                .cloned()
                .map(serde_json::from_value::<adam_protocol::InputResponse>)
                .transpose()
                .map_err(|_| {
                    adam_harness::HarnessError::message("Native answer source is malformed.")
                })?;
            if decision.response.is_some() && decision.response != native_response {
                return Err(adam_harness::HarnessError::message(
                    "The native answer changed at its selected source coordinate.",
                ));
            }
        }
        if let adam_harness::usage_handoff::SessionDeliveryCarrierSelection::ApprovalCandidate {
            candidate_id,
        } = &decision.carrier
        {
            let admitted = |prior: &adam_harness::usage_handoff::SessionDeliveryDecision| {
                prior.selector.as_ref() == Some(selector)
                    && matches!(&prior.outcome,adam_harness::usage_handoff::SessionDeliveryDecisionOutcome::ApprovalAdmitted{candidate_id:Some(id)} if id==candidate_id)
            };
            let local = self.0.decisions.lock().iter().any(admitted);
            let durable=self.0.state.records.iter().any(|record|{let adam_workflow::store::SessionJournalRecord::Publication(record)=record else{return false;};if !self.0.state.steps.iter().any(|step|step.step_id==record.key.step_id && step.status==adam_workflow::StepStatus::Completed && step.attempt==record.receipt.committed_attempt){return false;}let Ok(binding)=serde_json::from_slice::<SourceBinding>(&record.binding)else{return false;};matches!(binding.detail,SourceDetail::Decisions{decisions} if decisions.iter().any(admitted))});
            if !local && !durable {
                return Err(adam_harness::HarnessError::message(
                    "The approval candidate has no completed native deciding source.",
                ));
            }
        }
        let source_auth = match &event.data {
            adam_workflow::EventData::RunCreated { input, .. } => input
                .get("serializedContext")
                .and_then(|context| context.get("eve.auth")),
            adam_workflow::EventData::HookReceived { payload, .. } => payload.get("auth"),
            _ => None,
        };
        let actual_auth = match &decision.carrier {
            adam_harness::usage_handoff::SessionDeliveryCarrierSelection::AttributedResponse {
                index,
            } => input
                .attributed_input_responses
                .as_ref()
                .and_then(|responses| responses.get(*index))
                .map(|entry| &entry.auth),
            _ => input.message_auth.as_ref(),
        };
        if let Some(actual) = actual_auth
            && serde_json::to_value(actual)
                .ok()
                .as_ref()
                .filter(|auth| !auth.is_null())
                != source_auth.filter(|auth| !auth.is_null())
        {
            return Err(adam_harness::HarnessError::message(
                "Native delivery responder differs from its source.",
            ));
        }
        self.0.decisions.lock().push(decision);
        Ok(())
    }
}

/// Resolves aliases from the backend's actual registered source list, including aliases
/// delivered before their canonical carrier has been processed. No payload ID is consulted.
pub(crate) async fn ingress_aliases(
    workflow: &adam_workflow::WorkflowCtx,
    event_id: &str,
) -> SessionResult<Vec<usize>> {
    let input = serde_json::json!({"eventId":event_id});
    let value = workflow
        .step(
            "classifySessionIngressSource",
            input,
            |step, input| async move {
                let state = DeliveryState::load(step.engine.store(), &step.run_id)
                    .await
                    .map_err(super::delivery_publication::step_error)?
                    .ok_or_else(|| super::delivery_publication::step_error(invalid()))?;
                let event_id = input["eventId"]
                    .as_str()
                    .ok_or_else(|| super::delivery_publication::step_error(invalid()))?;
                let native = state.records.iter().find_map(|record| match record {
                    SessionJournalRecord::NativeIngress(native) if native.event_id == event_id => {
                        Some(native)
                    }
                    _ => None,
                });
                let Some(native) = native else {
                    // Internal workflow/timer sources intentionally have no public registration.
                    if state.events.iter().any(|event| {
                        event.event_id == event_id
                            && event.run_id == step.run_id
                            && matches!(event.data, EventData::HookReceived { .. })
                    }) {
                        return Ok(serde_json::json!([]));
                    }
                    return Err(super::delivery_publication::step_error(invalid()));
                };
                let mut aliases = Vec::new();
                for registered in &native.registered {
                    let delivery = state
                        .terminal
                        .deliveries
                        .iter()
                        .find(|delivery| delivery.delivery_id == registered.delivery_id)
                        .ok_or_else(|| super::delivery_publication::step_error(invalid()))?;
                    if delivery.sources.first() != Some(&registered.source) {
                        let ordinal = match &registered.source {
                            adam_workflow::store::SessionNativeSource::Inbox {
                                event_id: source,
                                payload_ordinal,
                                ..
                            } if source == event_id => *payload_ordinal,
                            _ => return Err(super::delivery_publication::step_error(invalid())),
                        };
                        aliases.push(ordinal);
                    }
                }
                Ok(serde_json::json!(aliases))
            },
        )
        .await?;
    Ok(serde_json::from_value(value)?)
}

#[cfg(test)]
mod normalized_source_tests {
    use super::*;

    #[test]
    fn normalized_source_keeps_canonical_event_bytes() {
        let event = adam_protocol::StreamEvent {
            body: adam_protocol::create_session_waiting_event("token"),
            meta: None,
        };
        let expected = serde_json::json!({
            "schema": 1, "run_id": "run", "publisher_step_id": "step",
            "original_input": {"input": "original"}, "completed": [],
            "detail": {"kind": "normalized", "event": serde_json::to_value(&event).unwrap(),
                "owner_turn": "turn"}
        });
        let binding = SourceBinding {
            schema: 1,
            run_id: "run".into(),
            publisher_step_id: "step".into(),
            original_input: serde_json::json!({"input": "original"}),
            completed: Vec::new(),
            detail: SourceDetail::Normalized {
                event: Box::new(event),
                owner_turn: Some("turn".into()),
            },
        };
        let bytes = serde_json::to_vec(&binding).unwrap();
        assert_eq!(serde_json::to_value(&binding).unwrap(), expected);
        let decoded: SourceBinding = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded, binding);
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
        eprintln!(
            "normalized_source_layout event={} detail={} binding={} canonical={}",
            std::mem::size_of::<adam_protocol::StreamEvent>(),
            std::mem::size_of::<SourceDetail>(),
            std::mem::size_of::<SourceBinding>(),
            String::from_utf8(bytes).unwrap()
        );
    }
}

#[cfg(test)]
mod completed_source_tests {
    use super::*;
    use adam_workflow::store::SessionCompletedSource;
    use serde_json::json;

    #[test]
    fn persisted_null_source_requires_exact_completed_event_and_status() {
        // Constructed persisted wire views; actual SQLite creation is covered by the store test.
        let step: Step = serde_json::from_value(json!({
            "runId":"null-run", "stepId":"finalizer", "stepName":"emitTerminalSessionCompletion",
            "status":"completed", "input":{"owned":"input"}, "output":null, "attempt":1,
            "createdAt":"2026-11-20T00:00:00Z", "updatedAt":"2026-11-20T00:00:00Z"
        }))
        .unwrap();
        assert!(step.output.is_none());
        let event: Event = serde_json::from_value(json!({
            "runId":"null-run", "eventId":"native-completed", "slot":1,
            "correlationId":"finalizer", "createdAt":"2026-11-20T00:00:00Z",
            "eventType":"step_completed", "stepName":"emitTerminalSessionCompletion",
            "result":null, "specVersion":7
        }))
        .unwrap();
        let source = SessionCompletedSource {
            step_id: step.step_id.clone(),
            input: step.input.clone(),
            output: JsonValue::Null,
        };
        assert!(
            verify_completed(
                "null-run",
                &source,
                std::slice::from_ref(&step),
                std::slice::from_ref(&event)
            )
            .is_ok()
        );
        assert!(verify_completed("null-run", &source, std::slice::from_ref(&step), &[]).is_err());
        let running = Step {
            status: StepStatus::Running,
            ..step.clone()
        };
        assert!(
            verify_completed(
                "null-run",
                &source,
                &[running],
                std::slice::from_ref(&event)
            )
            .is_err()
        );
        let nonnull = SessionCompletedSource {
            output: json!("not-null"),
            ..source.clone()
        };
        assert!(
            verify_completed(
                "null-run",
                &nonnull,
                std::slice::from_ref(&step),
                std::slice::from_ref(&event)
            )
            .is_err()
        );
        let foreign = SessionCompletedSource {
            input: json!({"foreign":"input"}),
            ..source.clone()
        };
        assert!(
            verify_completed(
                "null-run",
                &foreign,
                std::slice::from_ref(&step),
                std::slice::from_ref(&event)
            )
            .is_err()
        );
        let wrong = Event {
            data: EventData::StepCompleted {
                step_name: Some(step.step_name.clone()),
                result: json!(false),
            },
            ..event
        };
        assert!(verify_completed("null-run", &source, &[step], &[wrong]).is_err());
    }
}
