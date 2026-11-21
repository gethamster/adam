//! One native publisher for admission, consumption and completed-source settlement.
use super::delivery_state::{DeliveryState, SourceBinding, SourceDetail, invalid};
use crate::error::SessionResult;
use adam_protocol::{CommitLine, JsonValue, SessionRecord, SessionScope, StoredSessionLine};
use adam_workflow::store::{
    OwnedPublication, PublicationAppend, PublicationKey, PublicationReceipt, SESSION_LINES_STREAM,
    SessionCompletedSource, SessionPublicationTransition, SessionTerminalDelta,
};
use adam_workflow::{StepCtx, WorkflowCtx};
use bytes::Bytes;

pub(crate) fn fact(kind: &str, data: JsonValue, turn: Option<&str>) -> SessionResult<JsonValue> {
    Ok(serde_json::to_value(SessionRecord {
        record_type: kind.into(),
        data,
        scope: turn.map(|turn| SessionScope {
            turn_id: Some(turn.into()),
            ..Default::default()
        }),
    })?)
}

pub(crate) async fn publish(
    step: &StepCtx,
    input: &JsonValue,
    ordinal: u64,
    delta: SessionTerminalDelta,
    facts: Vec<JsonValue>,
    completed: Vec<SessionCompletedSource>,
) -> SessionResult<Option<PublicationReceipt>> {
    publish_with_detail(
        step,
        input,
        ordinal,
        delta,
        facts,
        completed,
        SourceDetail::Transition,
        Vec::new(),
    )
    .await
}

async fn publish_with_detail(
    step: &StepCtx,
    input: &JsonValue,
    ordinal: u64,
    delta: SessionTerminalDelta,
    facts: Vec<JsonValue>,
    completed: Vec<SessionCompletedSource>,
    detail: SourceDetail,
    extra: Vec<PublicationAppend>,
) -> SessionResult<Option<PublicationReceipt>> {
    let store = step.engine.store();
    let Some(state) = DeliveryState::load(store, &step.run_id).await? else {
        return Ok(None);
    };
    let owner = step.owner.as_ref().ok_or_else(invalid)?;
    let native = store.get_step(&step.run_id, &step.step_id).await?;
    if native.input != *input || native.step_name != step.step_name {
        return Err(invalid());
    }
    let writer = step.writable(Some(SESSION_LINES_STREAM))?;
    writer.write_many(Vec::new()).await?;
    for source in &completed {
        super::delivery_state::verify_completed(&step.run_id, source, &state.steps, &state.events)?;
    }
    let mut request = build_owned_publication(
        step,
        input,
        ordinal,
        &state,
        &native,
        PublicationParts {
            delta,
            facts,
            completed,
            detail,
            extra,
        },
    )?;
    loop {
        match store
            .publish_owned(&step.run_id, request.clone(), owner)
            .await
        {
            Ok(receipt) => return Ok(Some(receipt)),
            Err(original) => {
                // A transaction may have committed before its ACK was lost. Read exact stored
                // framing and bytes, then fence again; never infer completion from the error.
                let recovered = DeliveryState::load(store, &step.run_id).await?;
                writer.write_many(Vec::new()).await?;
                if let Some(record) = recovered.as_ref().and_then(|state| {
                    state.records.iter().find_map(|record| match record {
                        adam_workflow::store::SessionJournalRecord::Publication(record)
                            if record.key == request.key =>
                        {
                            Some(record)
                        }
                        _ => None,
                    })
                }) {
                    if record.binding == request.binding.as_ref()
                        && record.transition == request.transition.as_ref()
                        && record.appends.len() == request.appends.len()
                        && record
                            .appends
                            .iter()
                            .zip(&request.appends)
                            .all(|(stored, actual)| {
                                stored.name == actual.name
                                    && stored.chunks.len() == actual.chunks.len()
                                    && stored.chunks.iter().zip(&actual.chunks).all(
                                        |(stored, actual)| stored.as_slice() == actual.as_ref(),
                                    )
                            })
                    {
                        return Ok(Some(record.receipt.clone()));
                    }
                    return Err(invalid());
                }
                if matches!(&original, adam_workflow::WorldError::EntityConflict(_))
                    && let Some(recovered) = recovered
                {
                    let suffix = (request.expected_receipt_tail + 1) as usize;
                    if recovered.terminal.private_tail > request.expected_receipt_tail
                        && recovered.records.get(suffix..).is_some_and(|records| {
                            !records.is_empty()
                                && records.iter().all(|record| {
                                    matches!(
                                        record,
                                        adam_workflow::store::SessionJournalRecord::NativeIngress(
                                            _
                                        )
                                    )
                                })
                        })
                    {
                        // Only verified registrations raced this unchanged transition. Retry the
                        // same guarded append; never rerun a model, adapter, or authored hook.
                        request.expected_receipt_tail = recovered.terminal.private_tail;
                        continue;
                    }
                }
                return Err(original.into());
            }
        }
    }
}

struct PublicationParts {
    delta: SessionTerminalDelta,
    facts: Vec<JsonValue>,
    completed: Vec<SessionCompletedSource>,
    detail: SourceDetail,
    extra: Vec<PublicationAppend>,
}

fn build_owned_publication(
    step: &StepCtx,
    input: &JsonValue,
    ordinal: u64,
    state: &DeliveryState,
    native: &adam_workflow::Step,
    parts: PublicationParts,
) -> SessionResult<OwnedPublication> {
    let PublicationParts {
        delta,
        facts,
        completed,
        detail,
        mut extra,
    } = parts;
    let key_attempt = if matches!(&detail, SourceDetail::Transition) {
        None
    } else {
        Some(step.attempt)
    };
    let binding = SourceBinding {
        schema: 1,
        run_id: step.run_id.clone(),
        publisher_step_id: step.step_id.clone(),
        original_input: input.clone(),
        completed,
        detail,
    };
    let transition = SessionPublicationTransition {
        terminal: delta,
        source: serde_json::to_value(&binding)?,
    };
    let mut appends = if facts.is_empty() {
        Vec::new()
    } else {
        vec![PublicationAppend {
            name: SESSION_LINES_STREAM.into(),
            chunks: vec![Bytes::from(
                adam_protocol::encode_session_line(&StoredSessionLine::Commit(CommitLine {
                    at: native.created_at.to_rfc3339(),
                    facts,
                }))
                .map_err(|_| invalid())?,
            )],
        }]
    };
    appends.append(&mut extra);
    Ok(OwnedPublication {
        original_step_input: input.clone(),
        key: PublicationKey {
            step_id: step.step_id.clone(),
            attempt: key_attempt,
            ordinal,
        },
        expected_receipt_tail: state.terminal.private_tail,
        binding: Bytes::from(serde_json::to_vec(&binding)?),
        transition: Bytes::from(serde_json::to_vec(&transition)?),
        appends,
        close: Vec::new(),
    })
}

fn prewarmed(state: &DeliveryState) -> bool {
    state.events.iter().any(|event| {
        matches!(&event.data,
        adam_workflow::EventData::RunCreated { input, .. }
        if input.get("input").and_then(|input| input.get("message")).is_none_or(JsonValue::is_null))
    })
}

fn source_slot(
    state: &DeliveryState,
    delivery: &adam_workflow::store::SessionTerminalDelivery,
) -> Option<u64> {
    let id = match delivery.sources.first()? {
        adam_workflow::store::SessionNativeSource::Initial { event_id, .. }
        | adam_workflow::store::SessionNativeSource::Inbox { event_id, .. } => event_id,
    };
    state
        .events
        .iter()
        .find(|event| &event.event_id == id)
        .map(|event| event.slot)
}

fn first_message_slot(state: &DeliveryState) -> Option<u64> {
    state
        .terminal
        .deliveries
        .iter()
        .filter(|delivery| {
            matches!(
                delivery.kind,
                adam_workflow::SessionProjectionKind::Send
                    | adam_workflow::SessionProjectionKind::Respond
            )
        })
        .filter_map(|delivery| source_slot(state, delivery))
        .min()
}

fn deferred_control(
    state: &DeliveryState,
    delivery: &adam_workflow::store::SessionTerminalDelivery,
) -> bool {
    prewarmed(state)
        && matches!(
            delivery.kind,
            adam_workflow::SessionProjectionKind::Cancel
                | adam_workflow::SessionProjectionKind::Clear
                | adam_workflow::SessionProjectionKind::Compact
                | adam_workflow::SessionProjectionKind::UnsupportedControl
        )
        && source_slot(state, delivery)
            .is_some_and(|slot| first_message_slot(state).is_none_or(|first| slot < first))
}

pub(crate) async fn defer_prewarm_control(
    workflow: &WorkflowCtx,
    enabled: bool,
    event_id: &str,
) -> SessionResult<bool> {
    if !enabled {
        return Ok(false);
    }
    let result = workflow.step("deferPrewarmSessionControl", serde_json::json!({"eventId":event_id}), |step, input| async move {
        let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id).await.map_err(step_error)? else { return Ok(JsonValue::Bool(false)); };
        let event_id = input["eventId"].as_str().ok_or_else(|| step_error(invalid()))?;
        let deferred = state.terminal.deliveries.iter().any(|delivery| deferred_control(&state, delivery)
            && delivery.sources.iter().any(|source| matches!(source,
                adam_workflow::store::SessionNativeSource::Inbox { event_id: id, .. } if id == event_id)));
        Ok(JsonValue::Bool(deferred))
    }).await?;
    result.as_bool().ok_or_else(invalid)
}

fn flush_prewarm_controls(
    state: &DeliveryState,
    delta: &mut SessionTerminalDelta,
    facts: &mut Vec<JsonValue>,
) -> SessionResult<()> {
    for delivery in state
        .terminal
        .deliveries
        .iter()
        .filter(|delivery| delivery.settlement.is_none() && deferred_control(state, delivery))
    {
        if !delivery.admitted {
            delta.admitted.push(delivery.delivery_id.clone());
            facts.push(admission_fact(state, delivery)?);
        }
        let unsupported = unsupported_control(state, delivery)?;
        let decision = adam_workflow::store::SessionDeliverySettlement {
            delivery_id: delivery.delivery_id.clone(),
            outcome: if unsupported.is_some() {
                adam_protocol::DeliveryOutcome::Failed
            } else {
                adam_protocol::DeliveryOutcome::Ignored
            },
            turn_id: None,
            reason: unsupported.map(|control| control.reason),
            error: None,
        };
        facts.push(settlement_fact(&decision)?);
        delta.settled.push(decision);
    }
    Ok(())
}

pub(crate) async fn admit(
    workflow: &WorkflowCtx,
    enabled: bool,
    event_id: Option<&str>,
    ignored: bool,
) -> SessionResult<()> {
    let input = serde_json::json!({"nativeEventId":event_id,"ignored":ignored});
    if !enabled {
        return Ok(());
    }
    workflow
        .step(
            "admitSessionDelivery",
            input,
            move |step, input| async move {
                let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id)
                    .await
                    .map_err(step_error)?
                else {
                    return Ok(JsonValue::Null);
                };
                let event_id = input.get("nativeEventId").and_then(JsonValue::as_str);
                let mut delta = SessionTerminalDelta::default();
                let mut facts = Vec::new();
                if !state.terminal.started && prewarmed(&state) {
                    let message = state.terminal.deliveries.iter().any(|delivery| {
                        matches!(delivery.kind, adam_workflow::SessionProjectionKind::Send | adam_workflow::SessionProjectionKind::Respond)
                            && event_id.is_some_and(|id| delivery.sources.iter().any(|source| matches!(source,
                                adam_workflow::store::SessionNativeSource::Inbox { event_id, .. } if event_id == id)))
                    });
                    if !message { return Ok(JsonValue::Null); }
                }
                if !state.terminal.started {
                    delta.started = true;
                    facts.push(
                        fact("session.started", serde_json::json!({}), None).map_err(step_error)?,
                    );
                }
                if !state.terminal.started { flush_prewarm_controls(&state, &mut delta, &mut facts).map_err(step_error)?; }
                for delivery in &state.terminal.deliveries {
                    let selected = event_id.is_none_or(|id| {
                        delivery.sources.iter().any(|source| match source {
                            adam_workflow::store::SessionNativeSource::Initial {
                                event_id, ..
                            }
                            | adam_workflow::store::SessionNativeSource::Inbox {
                                event_id, ..
                            } => event_id == id,
                        })
                    });
                    if selected && !delivery.admitted {
                        delta.admitted.push(delivery.delivery_id.clone());
                        facts.push(admission_fact(&state, delivery).map_err(step_error)?);
                        if input.get("ignored").and_then(JsonValue::as_bool) == Some(true) {
                            let decision = adam_workflow::store::SessionDeliverySettlement {
                                delivery_id: delivery.delivery_id.clone(),
                                outcome: adam_protocol::DeliveryOutcome::Ignored,
                                turn_id: None,
                                reason: Some("duplicate-work-key".into()),
                                error: None,
                            };
                            facts.push(settlement_fact(&decision).map_err(step_error)?);
                            delta.settled.push(decision);
                        }
                    }
                }
                if delta.started || !delta.admitted.is_empty() {
                    publish(&step, &input, 0, delta, facts, Vec::new())
                        .await
                        .map_err(step_error)?;
                }
                Ok(JsonValue::Null)
            },
        )
        .await?;
    Ok(())
}

pub(crate) fn settlement_fact(
    decision: &adam_workflow::store::SessionDeliverySettlement,
) -> SessionResult<JsonValue> {
    let mut data =
        serde_json::json!({"deliveryId":decision.delivery_id,"outcome":decision.outcome});
    if let Some(turn) = &decision.turn_id {
        data["turnId"] = serde_json::json!(turn);
    }
    if let Some(reason) = &decision.reason {
        data["reason"] = serde_json::json!(reason);
    }
    fact("delivery.settled", data, decision.turn_id.as_deref())
}

pub(crate) const PROFILE_KEY: &str = "eve.internal.sessionDeliveryPublication";
adam_context::context_key!(static PUBLICATION_PROFILE: bool = PROFILE_KEY);

pub(crate) fn enabled(context: &adam_protocol::JsonObject) -> bool {
    context.get(PROFILE_KEY).and_then(JsonValue::as_bool) == Some(true)
}

pub(crate) fn step_error(error: crate::error::SessionError) -> adam_workflow::StepError {
    if error.is_execution_ownership_lost() {
        adam_workflow::StepError::OwnershipLost
    } else {
        adam_workflow::StepError::fatal(error.to_string())
    }
}

/// Heap-backed native attempt capture; neither a capability nor restored from JSON.
#[derive(Clone)]
pub(crate) struct DeliveryCapture(pub(super) std::sync::Arc<CaptureInner>);
pub(super) struct CaptureInner {
    step: StepCtx,
    pub(super) input: JsonValue,
    pub(super) state: DeliveryState,
    ordinal: tokio::sync::Mutex<u64>,
    pub(super) decisions:
        parking_lot::Mutex<Vec<adam_harness::usage_handoff::SessionDeliveryDecision>>,
    failure: parking_lot::Mutex<Option<FrozenPublicationFailure>>,
    skipped: parking_lot::Mutex<Vec<super::delivery_state::DeliveryOrigin>>,
    pub(super) maintenance:
        parking_lot::Mutex<Option<adam_harness::usage_handoff::SessionMaintenanceDecision>>,
}

impl DeliveryCapture {
    pub(crate) fn prepare<'a>(
        step: &'a StepCtx,
        input: &'a JsonValue,
        origins: &'a [super::delivery_state::DeliveryOrigin],
        control: bool,
    ) -> futures::future::BoxFuture<'a, SessionResult<Option<Self>>> {
        Box::pin(async move {
            begin_step(step, input, origins, control).await?;
            Self::open(step, input).await
        })
    }

    pub(crate) async fn open(step: &StepCtx, input: &JsonValue) -> SessionResult<Option<Self>> {
        let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id).await? else {
            return Ok(None);
        };
        let native = state
            .steps
            .iter()
            .find(|native| native.step_id == step.step_id && native.run_id == step.run_id)
            .ok_or_else(invalid)?;
        if native.input != *input
            || native.attempt != step.attempt
            || native.status != adam_workflow::StepStatus::Running
        {
            return Err(invalid());
        }
        Ok(Some(Self(std::sync::Arc::new(CaptureInner {
            step: step.clone(),
            input: input.clone(),
            state,
            ordinal: tokio::sync::Mutex::new(0),
            decisions: parking_lot::Mutex::new(Vec::new()),
            failure: parking_lot::Mutex::new(None),
            skipped: parking_lot::Mutex::new(Vec::new()),
            maintenance: parking_lot::Mutex::new(None),
        }))))
    }
    pub(crate) fn ensure_live(&self) -> SessionResult<()> {
        match self.0.failure.lock().as_ref() {
            Some(error) => Err(crate::error::SessionError::Other(Box::new(
                error.original.clone(),
            ))),
            None => Ok(()),
        }
    }
    pub(crate) fn harness_failure(
        &self,
        error: crate::error::SessionError,
    ) -> adam_harness::HarnessError {
        adam_harness::HarnessError::SessionStreamWrite(
            retain_failure(&self.0.failure, error).writer,
        )
    }

    pub(crate) async fn publish_normalized(
        &self,
        event: &adam_protocol::StreamEvent,
        bytes: Bytes,
    ) -> SessionResult<u64> {
        if adam_workflow::body_guard::in_workflow_body_poll() {
            return Err(freeze_failure(
                &self.0.failure,
                crate::error::SessionError::message(
                    "Native Session publication must run inside a durable step.",
                ),
            ));
        }
        self.ensure_live()?;
        let capture = self.clone();
        let event = event.clone();
        let mut task = PublicationTask {
            failure: &self.0.failure,
            handle: tokio::spawn(async move { capture.normalized(&event, bytes).await }),
            armed: true,
        };
        let result = (&mut task.handle).await;
        task.armed = false;
        let index = match result {
            Ok(result) => result.map_err(|error| freeze_failure(&self.0.failure, error))?,
            Err(error) => {
                return Err(freeze_failure(
                    &self.0.failure,
                    crate::error::SessionError::Other(Box::new(error)),
                ));
            }
        };
        self.ensure_live()?;
        Ok(index)
    }

    pub(crate) async fn normalized(
        &self,
        event: &adam_protocol::StreamEvent,
        bytes: Bytes,
    ) -> SessionResult<u64> {
        let mut ordinal = self.0.ordinal.lock().await;
        self.ensure_live()?;
        let receipt = publish_with_detail(
            &self.0.step,
            &self.0.input,
            *ordinal,
            SessionTerminalDelta::default(),
            Vec::new(),
            Vec::new(),
            SourceDetail::Normalized {
                event: Box::new(event.clone()),
                owner_turn: self
                    .0
                    .state
                    .terminal
                    .turns
                    .iter()
                    .find(|turn| !turn.settled)
                    .map(|turn| turn.turn_id.clone()),
            },
            vec![PublicationAppend {
                name: "default".into(),
                chunks: vec![bytes],
            }],
        )
        .await;
        let receipt = match receipt {
            Ok(Some(receipt)) => receipt,
            Ok(None) => return Err(freeze_failure(&self.0.failure, invalid())),
            Err(error) => {
                return Err(freeze_failure(&self.0.failure, error));
            }
        };
        *ordinal += 1;
        receipt
            .ranges
            .iter()
            .find(|range| range.name == "default")
            .map(|range| range.first_index)
            .ok_or_else(|| freeze_failure(&self.0.failure, invalid()))
    }
    pub(crate) fn skipped(&self, origin: super::delivery_state::DeliveryOrigin) {
        self.0.skipped.lock().push(origin);
    }
    pub(crate) fn finish(&self) -> futures::future::BoxFuture<'_, SessionResult<()>> {
        Box::pin(async move {
            self.ensure_live()?;
            let decisions = self.0.decisions.lock().clone();
            let skipped = self.0.skipped.lock().clone();
            let mut ordinal = self.0.ordinal.lock().await;
            if !decisions.is_empty() {
                publish_with_detail(
                    &self.0.step,
                    &self.0.input,
                    *ordinal,
                    SessionTerminalDelta::default(),
                    Vec::new(),
                    Vec::new(),
                    SourceDetail::Decisions { decisions },
                    Vec::new(),
                )
                .await
                .map_err(|error| {
                    crate::error::SessionError::Other(Box::new(PublicationFailure(
                        std::sync::Arc::new(error),
                    )))
                })?;
                *ordinal += 1;
            }
            if !skipped.is_empty() {
                publish_with_detail(
                    &self.0.step,
                    &self.0.input,
                    *ordinal,
                    SessionTerminalDelta::default(),
                    Vec::new(),
                    Vec::new(),
                    SourceDetail::SkippedCarriers {
                        origins: skipped,
                        reason: "channel-dropped-input".into(),
                    },
                    Vec::new(),
                )
                .await
                .map_err(|error| {
                    crate::error::SessionError::Other(Box::new(PublicationFailure(
                        std::sync::Arc::new(error),
                    )))
                })?;
                *ordinal += 1;
            }
            let maintenance = self.0.maintenance.lock().clone();
            if let Some(decision) = maintenance {
                publish_with_detail(
                    &self.0.step,
                    &self.0.input,
                    *ordinal,
                    SessionTerminalDelta::default(),
                    Vec::new(),
                    Vec::new(),
                    SourceDetail::Maintenance { decision },
                    Vec::new(),
                )
                .await
                .map_err(|error| {
                    crate::error::SessionError::Other(Box::new(PublicationFailure(
                        std::sync::Arc::new(error),
                    )))
                })?;
                *ordinal += 1;
            }
            Ok(())
        })
    }
}
pub(crate) async fn begin_step(
    step: &StepCtx,
    input: &JsonValue,
    origins: &[super::delivery_state::DeliveryOrigin],
    control: bool,
) -> SessionResult<()> {
    let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id).await? else {
        return Ok(());
    };
    let mut delta = SessionTerminalDelta::default();
    let mut facts = Vec::new();
    if !state.terminal.started {
        delta.started = true;
        facts.push(fact("session.started", serde_json::json!({}), None)?);
    }
    if !state.terminal.started {
        flush_prewarm_controls(&state, &mut delta, &mut facts)?;
    }
    let owner_turn = state
        .terminal
        .turns
        .iter()
        .find(|turn| !turn.settled)
        .map(|turn| turn.turn_id.clone())
        .unwrap_or_else(|| step.step_id.clone());
    let ids = state.origin_ids(origins)?;
    for id in ids {
        let delivery = state
            .terminal
            .deliveries
            .iter()
            .find(|delivery| delivery.delivery_id == id)
            .ok_or_else(invalid)?;
        if !delivery.admitted {
            delta.admitted.push(id.clone());
            facts.push(admission_fact(&state, delivery)?);
        }
        if !control && delivery.consumed_turn.is_none() && delivery.settlement.is_none() {
            delta
                .consumed
                .push(adam_workflow::store::SessionDeliveryConsumption {
                    delivery_id: id.clone(),
                    turn_id: owner_turn.clone(),
                });
            facts.push(fact(
                "delivery.consumed",
                serde_json::json!({"deliveryId":id,"turnId":owner_turn,"parts":[]}),
                Some(&owner_turn),
            )?);
        }
    }
    if !delta.consumed.is_empty()
        && !state
            .terminal
            .turns
            .iter()
            .any(|turn| turn.turn_id == owner_turn)
    {
        delta.turns.push(adam_workflow::store::SessionTerminalTurn {
            turn_id: owner_turn.clone(),
            settled: false,
        });
        let original: super::turn_step_types::TurnStepJournalInput =
            serde_json::from_value(input.clone())?;
        let follows = if original.session_state.snapshot.session.history.is_empty() {
            None
        } else {
            state
                .terminal
                .turns
                .last()
                .map(|turn| turn.turn_id.as_str())
        };
        facts.push(fact(
            "turn.started",
            serde_json::json!({"turnId":owner_turn,"cause":{"deliveryId":delta.consumed.first().ok_or_else(invalid)?.delivery_id},"follows":follows}),
            Some(&owner_turn),
        )?);
    }
    if !facts.is_empty() {
        publish(step, input, u64::MAX, delta, facts, Vec::new()).await?;
    }
    Ok(())
}

pub(crate) async fn initial_origins(
    workflow: &WorkflowCtx,
    enabled: bool,
) -> SessionResult<Vec<super::delivery_state::DeliveryOrigin>> {
    if !enabled {
        return Ok(Vec::new());
    }
    let value = workflow
        .step(
            "sessionDeliveryInitialSources",
            JsonValue::Null,
            |step, _| async move {
                let state = DeliveryState::load(step.engine.store(), &step.run_id)
                    .await
                    .map_err(step_error)?
                    .ok_or_else(|| {
                        adam_workflow::StepError::fatal("Native Session baseline is missing.")
                    })?;
                let origins = state
                    .terminal
                    .deliveries
                    .iter()
                    .flat_map(|delivery| delivery.sources.iter())
                    .filter_map(|source| match source {
                        adam_workflow::store::SessionNativeSource::Initial {
                            event_id,
                            payload_ordinal,
                        } => Some(super::delivery_state::DeliveryOrigin {
                            event_id: event_id.clone(),
                            payload_index: *payload_ordinal,
                            selected_index: *payload_ordinal,
                            response_indices: Vec::new(),
                        }),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                serde_json::to_value(origins)
                    .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))
            },
        )
        .await?;
    Ok(serde_json::from_value(value)?)
}

#[derive(Clone, Debug)]
struct PublicationFailure(std::sync::Arc<crate::error::SessionError>);

#[derive(Clone)]
struct FrozenPublicationFailure {
    original: PublicationFailure,
    writer: adam_harness::session_stream_write_error::SessionStreamWriteError,
}

fn retain_failure(
    failure: &parking_lot::Mutex<Option<FrozenPublicationFailure>>,
    error: crate::error::SessionError,
) -> FrozenPublicationFailure {
    let mut failure = failure.lock();
    failure
        .get_or_insert_with(|| {
            let original = PublicationFailure(std::sync::Arc::new(error));
            let writer =
                adam_harness::session_stream_write_error::SessionStreamWriteError::from_writer(
                    Box::new(original.clone()),
                );
            FrozenPublicationFailure { original, writer }
        })
        .clone()
}

fn freeze_failure(
    failure: &parking_lot::Mutex<Option<FrozenPublicationFailure>>,
    error: crate::error::SessionError,
) -> crate::error::SessionError {
    crate::error::SessionError::Other(Box::new(retain_failure(failure, error).original))
}

struct PublicationTask<'a> {
    failure: &'a parking_lot::Mutex<Option<FrozenPublicationFailure>>,
    handle: tokio::task::JoinHandle<SessionResult<u64>>,
    armed: bool,
}

impl Drop for PublicationTask<'_> {
    fn drop(&mut self) {
        if self.armed {
            // Abort requests cancellation, not rollback: a native commit or its ACK may race it.
            // Freeze the attempt before requesting abort so no later publication can succeed.
            freeze_failure(
                self.failure,
                crate::error::SessionError::message(
                    "The native Session publication outcome was not observed.",
                ),
            );
            self.handle.abort();
        }
    }
}

impl std::fmt::Display for PublicationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self.0.as_ref(), f)
    }
}
impl std::error::Error for PublicationFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}
pub(crate) fn is_publication_failure(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if error.is::<PublicationFailure>() {
            return true;
        }
        cause = match error.downcast_ref::<crate::error::SessionError>() {
            Some(crate::error::SessionError::Other(inner)) => Some(inner.as_ref()),
            _ => error.source(),
        };
    }
    false
}

/// Reads presentation data only from this registered command's immutable native source.
pub(crate) fn unsupported_control(
    state: &DeliveryState,
    delivery: &adam_workflow::store::SessionTerminalDelivery,
) -> SessionResult<Option<adam_protocol::session::UnsupportedSessionControl>> {
    if delivery.kind != adam_workflow::SessionProjectionKind::UnsupportedControl {
        return Ok(None);
    }
    let Some(adam_workflow::store::SessionNativeSource::Inbox {
        event_id,
        payload_ordinal: 0,
        ..
    }) = delivery.sources.first()
    else {
        return Err(invalid());
    };
    let event = state
        .events
        .iter()
        .find(|event| event.event_id == *event_id && event.run_id == state.terminal.session_run_id)
        .ok_or_else(invalid)?;
    let adam_workflow::EventData::HookReceived { payload, .. } = &event.data else {
        return Err(invalid());
    };
    let control =
        adam_protocol::session::unsupported_session_control(payload).ok_or_else(invalid)?;
    if control.delivery_id != delivery.delivery_id {
        return Err(invalid());
    }
    Ok(Some(control))
}

/// Settles only a backend-registered unsupported source; caller JSON supplies no authority.
pub(crate) async fn settle_unsupported_control(
    workflow: &WorkflowCtx,
    enabled: bool,
    event_id: &str,
) -> SessionResult<bool> {
    if !enabled {
        return Ok(false);
    }
    let output = workflow
        .step(
            "settleUnsupportedSessionControl",
            serde_json::json!({"eventId":event_id}),
            |step, input| async move {
                let Some(state) = DeliveryState::load(step.engine.store(), &step.run_id)
                    .await
                    .map_err(step_error)?
                else {
                    return Ok(JsonValue::Bool(false));
                };
                let id = input["eventId"]
                    .as_str()
                    .ok_or_else(|| step_error(invalid()))?;
                let delivery = state
                    .terminal
                    .deliveries
                    .iter()
                    .find(|delivery| {
                        delivery.sources.iter().any(|source| {
                            matches!(source,
            adam_workflow::store::SessionNativeSource::Inbox { event_id, .. } if event_id == id)
                        })
                    })
                    .ok_or_else(|| step_error(invalid()))?;
                let control = unsupported_control(&state, delivery)
                    .map_err(step_error)?
                    .ok_or_else(|| step_error(invalid()))?;
                if delivery.settlement.is_some() || deferred_control(&state, delivery) {
                    return Ok(JsonValue::Bool(true));
                }
                let mut delta = SessionTerminalDelta::default();
                let mut facts = Vec::new();
                if !delivery.admitted {
                    delta.admitted.push(delivery.delivery_id.clone());
                    facts.push(admission_fact(&state, delivery).map_err(step_error)?);
                }
                let decision = adam_workflow::store::SessionDeliverySettlement {
                    delivery_id: delivery.delivery_id.clone(),
                    outcome: adam_protocol::DeliveryOutcome::Failed,
                    turn_id: None,
                    reason: Some(control.reason),
                    error: None,
                };
                facts.push(settlement_fact(&decision).map_err(step_error)?);
                delta.settled.push(decision);
                publish(&step, &input, 0, delta, facts, Vec::new())
                    .await
                    .map_err(step_error)?;
                Ok(JsonValue::Bool(true))
            },
        )
        .await?;
    output.as_bool().ok_or_else(invalid)
}

pub(crate) fn admission_fact(
    state: &DeliveryState,
    delivery: &adam_workflow::store::SessionTerminalDelivery,
) -> SessionResult<JsonValue> {
    let mut data = serde_json::json!({"deliveryId":delivery.delivery_id});
    if let Some(control) = unsupported_control(state, delivery)? {
        data["source"] = serde_json::json!({"control":control.kind});
    } else if matches!(
        delivery.kind,
        adam_workflow::SessionProjectionKind::Cancel
            | adam_workflow::SessionProjectionKind::Clear
            | adam_workflow::SessionProjectionKind::Compact
            | adam_workflow::SessionProjectionKind::End
    ) {
        data["source"] = serde_json::json!({"control":delivery.kind});
    } else if let Some(channel) = &delivery.channel {
        data["source"] = serde_json::json!({"channel":channel});
    }
    if let Some(principal) = &delivery.principal {
        let mut value = serde_json::json!({"id":principal.id,"type":principal.principal_type});
        if let Some(issuer) = &principal.issuer {
            value["issuer"] = serde_json::json!(issuer);
        }
        data["principal"] = value;
    }
    fact("delivery.admitted", data, None)
}

pub(crate) async fn settle_cancel_command(
    workflow: &WorkflowCtx,
    enabled: bool,
    event_id: &str,
    applied: bool,
) -> SessionResult<()> {
    if !enabled {
        return Ok(());
    }
    let input = serde_json::json!({"eventId":event_id,"applied":applied});
    workflow.step("settleSessionCancelDelivery",input,|step,input|async move {
        let state=DeliveryState::load(step.engine.store(),&step.run_id).await.map_err(step_error)?.ok_or_else(||step_error(invalid()))?;
        let id=input["eventId"].as_str().ok_or_else(||step_error(invalid()))?;
        let mut delta=SessionTerminalDelta::default();let mut facts=Vec::new();
        for delivery in &state.terminal.deliveries {
            if delivery.kind!=adam_workflow::SessionProjectionKind::Cancel || delivery.settlement.is_some() || !delivery.sources.iter().any(|source|matches!(source,adam_workflow::store::SessionNativeSource::Inbox{event_id,..} if event_id==id)){continue;}
            if !delivery.admitted {return Err(step_error(invalid()));}
            let decision=adam_workflow::store::SessionDeliverySettlement{delivery_id:delivery.delivery_id.clone(),outcome:if input["applied"].as_bool()==Some(true){adam_protocol::DeliveryOutcome::Applied}else{adam_protocol::DeliveryOutcome::Ignored},turn_id:None,reason:None,error:None};
            facts.push(settlement_fact(&decision).map_err(step_error)?);delta.settled.push(decision);
        }
        if !facts.is_empty(){publish(&step,&input,0,delta,facts,Vec::new()).await.map_err(step_error)?;}
        Ok(JsonValue::Null)
    }).await?;
    Ok(())
}

pub(crate) fn source_refusal(message: &str) -> crate::error::SessionError {
    crate::error::SessionError::Other(Box::new(PublicationFailure(std::sync::Arc::new(
        crate::error::SessionError::message(message),
    ))))
}

#[cfg(test)]
mod publication_task_tests {
    use super::{PublicationTask, freeze_failure};
    use crate::error::SessionError;
    use parking_lot::Mutex;
    use std::sync::Arc;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn native_publication_profile_survives_context_roundtrip_without_backfill() {
        for value in [true, false] {
            let original = adam_protocol::JsonObject::from_iter([(
                super::PROFILE_KEY.into(),
                serde_json::json!(value),
            )]);
            let context = adam_context::deserialize_context(original.clone())
                .await
                .unwrap();
            let restored = adam_context::serialize_context(&context).unwrap();
            assert_eq!(restored, original);
            assert_eq!(super::enabled(&restored), value);
        }
        let original = adam_protocol::JsonObject::new();
        let context = adam_context::deserialize_context(original.clone())
            .await
            .unwrap();
        assert_eq!(adam_context::serialize_context(&context).unwrap(), original);
        assert!(!super::enabled(&original));
        assert!(
            adam_context::deserialize_context(adam_protocol::JsonObject::from_iter([(
                super::PROFILE_KEY.into(),
                serde_json::json!("true"),
            )]))
            .await
            .is_err()
        );
    }

    #[test]
    fn publication_failure_keeps_the_first_error() {
        let failure = Mutex::new(None);
        let first = freeze_failure(&failure, SessionError::message("first publication error"));
        let original = failure.lock().as_ref().unwrap().original.0.clone();
        let later = freeze_failure(&failure, SessionError::message("later publication error"));
        assert_eq!(first.to_string(), "first publication error");
        assert_eq!(later.to_string(), "first publication error");
        assert!(Arc::ptr_eq(
            &original,
            &failure.lock().as_ref().unwrap().original.0
        ));
        assert!(super::is_publication_failure(&later));
        let writer = failure.lock().as_ref().unwrap().writer.clone();
        let retained = super::retain_failure(&failure, SessionError::message("another error"));
        assert!(writer.same_failure(&retained.writer));
        let wrapped = SessionError::from(adam_harness::HarnessError::SessionStreamWrite(
            retained.writer,
        ));
        assert!(super::is_publication_failure(&wrapped));
    }

    #[tokio::test]
    async fn dropping_publication_task_freezes_before_aborting_and_preserves_prior_error() {
        struct Aborted(Option<oneshot::Sender<()>>);
        impl Drop for Aborted {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    let _ = sender.send(());
                }
            }
        }
        let failure = Mutex::new(None);
        let (started, ready) = oneshot::channel();
        let (dropped, aborted) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let _aborted = Aborted(Some(dropped));
            let _ = started.send(());
            std::future::pending().await
        });
        ready.await.unwrap();
        let task = PublicationTask {
            failure: &failure,
            handle,
            armed: true,
        };
        drop(task);
        let original = failure.lock().as_ref().unwrap().original.0.clone();
        assert_eq!(
            original.to_string(),
            "The native Session publication outcome was not observed."
        );
        tokio::time::timeout(std::time::Duration::from_secs(5), aborted)
            .await
            .unwrap()
            .unwrap();
        let later = freeze_failure(&failure, SessionError::message("late completion error"));
        assert!(Arc::ptr_eq(
            &original,
            &failure.lock().as_ref().unwrap().original.0
        ));
        assert_eq!(later.to_string(), original.to_string());
    }
}
