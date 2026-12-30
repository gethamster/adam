//! One native publisher for admission, consumption and completed-source settlement.
#[path = "call_publication.rs"]
pub(super) mod call_publication;
#[path = "model_publication.rs"]
pub(super) mod model_publication;
#[path = "source_current.rs"]
mod source_current;
#[path = "task_publication.rs"]
pub(crate) mod task_publication;
#[path = "workflow_call_publication.rs"]
pub(crate) mod workflow_call_publication;
#[path = "workflow_child_publication.rs"]
pub(crate) mod workflow_child_publication;
use super::delivery_state::{
    CheckedRecords, DeliveryState, NativeCallBinding, NativeCallEvent, NativeCallProjection,
    NativeProviderCall, SourceBinding, SourceDetail, invalid,
};
use crate::error::SessionResult;
use adam_harness::usage_handoff::{
    ProviderCallCommit, ProviderCallDescriptor, ProviderCallLookup, ProviderCallOwner,
    ProviderCallSource, SessionDeliveryContent, WeakProviderCallEmitFn,
};
use adam_protocol::{CommitLine, JsonValue, SessionRecord, SessionScope, StoredSessionLine};
use adam_workflow::store::{
    OwnedPublication, PublicationAppend, PublicationKey, PublicationReceipt, SESSION_LINES_STREAM,
    SessionCompletedSource, SessionTerminalDelta, SessionTerminalState,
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

pub(crate) fn validate_call_publications(state: &mut DeliveryState) -> SessionResult<()> {
    call_publication::validate(state)
}

pub(crate) fn validate_model_publications(state: &mut DeliveryState) -> SessionResult<()> {
    model_publication::validate(state)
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
    let known = Known::default();
    publish_known(
        step, input, ordinal, delta, facts, completed, detail, extra, known,
    )
    .await
}

/// As [`publish`], for a step that has just loaded `state` to decide what it saves.
pub(super) async fn publish_from(
    state: &DeliveryState,
    step: &StepCtx,
    input: &JsonValue,
    ordinal: u64,
    delta: SessionTerminalDelta,
    facts: Vec<JsonValue>,
    completed: Vec<SessionCompletedSource>,
) -> SessionResult<Option<PublicationReceipt>> {
    publish_known(
        step,
        input,
        ordinal,
        delta,
        facts,
        completed,
        SourceDetail::Transition,
        Vec::new(),
        Known {
            loaded: Some(state),
            checked: None,
        },
    )
    .await
}

/// Saves one record of `step` that changes nothing in the session, as a step that runs beside a
/// turn step would.
#[cfg(feature = "test-seams")]
pub async fn save_for_test(step: &StepCtx, input: &JsonValue) -> SessionResult<bool> {
    let delta = SessionTerminalDelta::default();
    let receipt = publish(step, input, 0, delta, Vec::new(), Vec::new()).await?;
    Ok(receipt.is_some())
}

/// What a step already knows of its session when it saves.
#[derive(Clone, Copy, Default)]
struct Known<'a> {
    /// The state it has just loaded, to decide what it saves.
    loaded: Option<&'a DeliveryState>,
    /// The saved records it has already checked.
    checked: Option<&'a CheckedRecords>,
}

/// Reads the step that saves, and checks that this attempt still owns it.
async fn owned_step(step: &StepCtx, input: &JsonValue) -> SessionResult<adam_workflow::Step> {
    let native = step
        .engine
        .store()
        .get_step(&step.run_id, &step.step_id)
        .await?;
    if native.input != *input || native.step_name != step.step_name {
        return Err(invalid());
    }
    let writer = step.writable(Some(SESSION_LINES_STREAM))?;
    writer.write_many(Vec::new()).await?;
    Ok(native)
}

/// Saves one publication. A state the step has just loaded is used when nothing was saved since;
/// the save itself refuses it when something arrives after that check.
async fn publish_known(
    step: &StepCtx,
    input: &JsonValue,
    ordinal: u64,
    delta: SessionTerminalDelta,
    facts: Vec<JsonValue>,
    completed: Vec<SessionCompletedSource>,
    detail: SourceDetail,
    extra: Vec<PublicationAppend>,
    known: Known<'_>,
) -> SessionResult<Option<PublicationReceipt>> {
    let store = step.engine.store();
    let checked = known.checked;
    let selected = completed
        .iter()
        .map(|source| source.step_id.clone())
        .chain(std::iter::once(step.step_id.clone()))
        .collect::<Vec<_>>();
    let owner = step.owner.as_ref();
    let mut fresh = None;
    let mut native = None;
    if let Some(loaded) = known.loaded.filter(|state| state.selects(&selected)) {
        native = Some(owned_step(step, input).await?);
        // Last, so that only what arrives from here on is left to the save to refuse.
        if loaded.is_current(store).await? {
            fresh = Some(loaded);
        }
    }
    let reloaded;
    let state = match fresh {
        Some(state) => state,
        None => {
            let Some(state) = DeliveryState::load_selected_in_step(
                store,
                &step.run_id,
                &selected,
                false,
                checked,
            )
            .await?
            else {
                return Ok(None);
            };
            reloaded = state;
            native = Some(owned_step(step, input).await?);
            &reloaded
        }
    };
    let owner = owner.ok_or_else(|| invalid())?;
    let native = native.ok_or_else(|| invalid())?;
    let writer = step.writable(Some(SESSION_LINES_STREAM))?;
    for source in &completed {
        state.verify_completed(source)?;
    }
    let mut request = build_owned_publication(
        step,
        input,
        ordinal,
        state,
        &native,
        PublicationParts {
            delta,
            facts,
            completed,
            detail,
            extra,
        },
    )?;
    if let Some(saved) = store
        .session_publication(&step.run_id, &request.key)
        .await?
    {
        // Derived current rows already describe the post-commit state. Reusing the exact
        // recorded batch must precede trying to apply the same state transition again.
        let mut saved_binding: SourceBinding = serde_json::from_slice(&saved.binding)?;
        saved_binding.current = None;
        let fresh_binding: SourceBinding = serde_json::from_slice(&request.binding)?;
        let saved_transition: adam_workflow::store::SessionPublicationTransition =
            serde_json::from_slice(&saved.transition)?;
        let fresh_transition: adam_workflow::store::SessionPublicationTransition =
            serde_json::from_slice(&request.transition)?;
        if serde_json::to_value(saved_binding)? != serde_json::to_value(fresh_binding)?
            || serde_json::to_value(saved_transition.terminal)?
                != serde_json::to_value(fresh_transition.terminal)?
        {
            return Err(invalid());
        }
        request.binding = Bytes::from(saved.binding);
        request.transition = Bytes::from(saved.transition);
    } else if store.supports_session_cursor()
        && store.load_session_cursor(&step.run_id).await?.is_some()
    {
        attach_current_projection(step, state, &mut request).await?;
    }
    loop {
        match store
            .publish_owned(&step.run_id, request.clone(), owner)
            .await
        {
            Ok(receipt) => return Ok(Some(receipt)),
            Err(original) => {
                // A transaction may have committed before its ACK was lost. Read exact stored
                // framing and bytes, then fence again; never infer completion from the error.
                writer.write_many(Vec::new()).await?;
                if let Some(record) = store
                    .session_publication(&step.run_id, &request.key)
                    .await?
                {
                    if record.key != request.key {
                        return Err(invalid());
                    }
                    if record.close == request.close
                        && record.binding == request.binding.as_ref()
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
                let recovered = DeliveryState::load_in_step(store, &step.run_id, checked).await?;
                if matches!(&original, adam_workflow::WorldError::EntityConflict(_))
                    && let Some(recovered) = recovered
                    && recovered.terminal.private_tail > request.expected_receipt_tail
                    && match saved_meanwhile(
                        store,
                        step,
                        request.expected_receipt_tail,
                        recovered.terminal.private_tail,
                    )
                    .await?
                    {
                        Meanwhile::Ingress => true,
                        Meanwhile::OtherSteps => still_holds(&state.terminal, &recovered.terminal),
                        Meanwhile::ThisStep => false,
                    }
                {
                    // Only verified registrations, or records of other steps that leave open
                    // what this transition is about, raced it. Retry the same guarded append;
                    // never rerun a model, adapter, or authored hook.
                    request.expected_receipt_tail = recovered.terminal.private_tail;
                    if serde_json::from_slice::<SourceBinding>(&request.binding)?
                        .current
                        .is_some()
                    {
                        attach_current_projection(step, &recovered, &mut request).await?;
                    }
                    continue;
                }
                return Err(original.into());
            }
        }
    }
}

/// Whether everything that was open when a step decided what it saves is still open unchanged.
/// Messages that arrived since do not matter.
fn still_holds(decided: &SessionTerminalState, now: &SessionTerminalState) -> bool {
    let turns = |state: &SessionTerminalState| {
        let open = state.turns.iter().filter(|turn| !turn.settled);
        open.cloned().collect::<Vec<_>>()
    };
    let interactions = |state: &SessionTerminalState| {
        let open = state.interactions.iter().filter(|open| !open.settled);
        open.cloned().collect::<Vec<_>>()
    };
    let mut deliveries = decided
        .deliveries
        .iter()
        .filter(|delivery| delivery.settlement.is_none());
    decided.started == now.started
        && decided.closed == now.closed
        && decided.ready == now.ready
        && turns(decided) == turns(now)
        && interactions(decided) == interactions(now)
        && deliveries.all(|delivery| now.deliveries.contains(delivery))
}

/// What was saved between a step's read of the state and its own save.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Meanwhile {
    /// Only messages and stops, which no step writes.
    Ingress,
    /// Also records of other steps.
    OtherSteps,
    /// Also a record of this step: its own saves take turns, so this is never a mere race.
    ThisStep,
}

async fn saved_meanwhile(
    store: &adam_workflow::SharedStore,
    step: &StepCtx,
    previous: i64,
    current: i64,
) -> SessionResult<Meanwhile> {
    let run = step.run_id.as_str();
    if previous < -1 || current <= previous {
        return Ok(Meanwhile::ThisStep);
    }
    let mut found = Meanwhile::Ingress;
    let mut next = (previous + 1) as u64;
    let end = (current + 1) as u64;
    while next < end {
        let page = store
            .stream_chunks(
                run,
                adam_workflow::store::PUBLICATION_RECEIPTS_STREAM,
                next,
                (end - next).min(16) as usize,
            )
            .await?;
        if page.start_index != next || page.chunks.is_empty() {
            return Err(invalid());
        }
        for bytes in page.chunks {
            if next >= end {
                return Err(invalid());
            }
            use adam_workflow::store::SessionJournalRecord;
            match SessionJournalRecord::decode(&bytes, next)? {
                SessionJournalRecord::NativeIngress(_) => {}
                SessionJournalRecord::Publication(record) if record.key.step_id != step.step_id => {
                    found = Meanwhile::OtherSteps;
                }
                _ => return Ok(Meanwhile::ThisStep),
            }
            next += 1;
        }
    }
    Ok(found)
}

async fn attach_current_projection(
    step: &StepCtx,
    state: &DeliveryState,
    request: &mut OwnedPublication,
) -> SessionResult<()> {
    // An ingress race moves the receipt position. Re-derive current rows at that position;
    // an immutable old batch must not leave model ownership ordered against a stale tail.
    let mut source: SourceBinding = serde_json::from_slice(&request.binding)?;
    source.current = None;
    let mut transition: adam_workflow::store::SessionPublicationTransition =
        serde_json::from_slice(&request.transition)?;
    transition.source = serde_json::to_value(&source)?;
    request.binding = Bytes::from(serde_json::to_vec(&source)?);
    request.transition = Bytes::from(serde_json::to_vec(&transition)?);
    let preview = adam_workflow::store::PublicationRecord {
        version: 1,
        key: request.key.clone(),
        binding: request.binding.to_vec(),
        transition: request.transition.to_vec(),
        appends: request
            .appends
            .iter()
            .map(|append| adam_workflow::store::PublicationStoredAppend {
                name: append.name.clone(),
                chunks: append.chunks.iter().map(|chunk| chunk.to_vec()).collect(),
            })
            .collect(),
        close: request.close.clone(),
        receipt: PublicationReceipt {
            key: request.key.clone(),
            committed_attempt: step.attempt,
            receipt_index: (request.expected_receipt_tail + 1) as u64,
            ranges: Vec::new(),
        },
    };
    let mut current = model_publication::current_updates(state, step, &preview).await?;
    current
        .entries
        .extend(call_publication::current_updates(state, step, &preview).await?);
    current
        .entries
        .extend(NativeCallProjection::current_updates(state, step, &preview).await?);
    current
        .entries
        .extend(source_current::updates(state, step, &preview).await?);
    let mut binding: SourceBinding = serde_json::from_slice(&request.binding)?;
    binding.current = Some(current);
    let transition: adam_workflow::store::SessionPublicationTransition =
        serde_json::from_slice(&request.transition)?;
    request.binding = Bytes::from(serde_json::to_vec(&binding)?);
    request.transition = Bytes::from(serde_json::to_vec(
        &adam_workflow::store::SessionPublicationTransition {
            terminal: transition.terminal,
            source: serde_json::to_value(&binding)?,
        },
    )?);
    Ok(())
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
    let facts = model_publication::with_turn_closures(state, facts)?;
    let facts = call_publication::with_closures(state, facts)?;
    let key_attempt = if matches!(&detail, SourceDetail::Transition) {
        None
    } else {
        Some(step.attempt)
    };
    let compact = adam_workflow::store::compact_session_step(&native.step_name);
    let identity = state
        .sources
        .iter()
        .find(|source| source.step.step_id == native.step_id)
        .map(|source| source.proof.input.clone());
    let binding = SourceBinding {
        current: None,
        schema: if compact { 2 } else { 1 },
        run_id: step.run_id.clone(),
        publisher_step_id: step.step_id.clone(),
        original_input: (!compact).then(|| input.clone()),
        input_digest: if compact {
            Some(identity.ok_or_else(|| invalid())?)
        } else {
            None
        },
        completed,
        detail,
    };
    let binding_bytes = serde_json::to_vec(&binding)?;
    let delta_bytes = serde_json::to_vec(&delta)?;
    let mut transition_bytes =
        Vec::with_capacity(12 + delta_bytes.len() + 10 + binding_bytes.len() + 1);
    transition_bytes.extend_from_slice(b"{\"terminal\":");
    transition_bytes.extend_from_slice(&delta_bytes);
    transition_bytes.extend_from_slice(b",\"source\":");
    transition_bytes.extend_from_slice(&binding_bytes);
    transition_bytes.push(b'}');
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
        binding: Bytes::from(binding_bytes),
        transition: Bytes::from(transition_bytes),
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
    result.as_bool().ok_or_else(|| invalid())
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
                    }
                    // Initial publication can admit a racing inbox source before its reader
                    // recognizes the duplicate. Its actual ignored verdict still needs a result.
                    if selected
                        && input.get("ignored").and_then(JsonValue::as_bool) == Some(true)
                        && delivery.settlement.is_none()
                        && delivery.consumed_turn.is_none()
                    {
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
                if delta.started || !delta.admitted.is_empty() || !delta.settled.is_empty() {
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
    /// The saved records this attempt of the step has read and checked. They end with it.
    checked: CheckedRecords,
    owner_turn: parking_lot::Mutex<Option<String>>,
    provider_available: bool,
    provider_emitter: parking_lot::Mutex<Option<WeakProviderCallEmitFn>>,
    pub(super) decisions:
        parking_lot::Mutex<Vec<adam_harness::usage_handoff::SessionDeliveryDecision>>,
    failure: parking_lot::Mutex<Option<FrozenPublicationFailure>>,
    skipped: parking_lot::Mutex<Vec<super::delivery_state::DeliveryOrigin>>,
    pub(super) maintenance:
        parking_lot::Mutex<Option<adam_harness::usage_handoff::SessionMaintenanceDecision>>,
}

// Called only when the existing publication task is polled. Constructing the large
// normalized body here keeps that future out of the task's parent-stack carrier.
fn normalized_publication_body(
    capture: DeliveryCapture,
    event: adam_protocol::StreamEvent,
    bytes: Bytes,
) -> futures::future::BoxFuture<'static, SessionResult<u64>> {
    Box::pin(async move { capture.normalized(&event, bytes).await })
}

impl DeliveryCapture {
    pub(crate) fn prepare<'a>(
        step: &'a StepCtx,
        input: &'a JsonValue,
        origins: &'a [super::delivery_state::DeliveryOrigin],
        consume: bool,
        held: &'a [adam_protocol::SessionDeliveryCarrier],
    ) -> futures::future::BoxFuture<'a, SessionResult<Option<Self>>> {
        Box::pin(async move {
            let checked = CheckedRecords::new();
            let loaded = begin_step(step, input, origins, consume, &[], u64::MAX, &checked).await?;
            Self::open(step, input, held, checked, loaded).await
        })
    }

    async fn open(
        step: &StepCtx,
        input: &JsonValue,
        held: &[adam_protocol::SessionDeliveryCarrier],
        checked: CheckedRecords,
        loaded: Option<DeliveryState>,
    ) -> SessionResult<Option<Self>> {
        let store = step.engine.store();
        let current = match loaded {
            Some(state) if state.is_current(store).await? => Some(state),
            _ => DeliveryState::load_in_step(store, &step.run_id, Some(&checked)).await?,
        };
        let Some(mut state) = current else {
            return Ok(None);
        };
        let native = state
            .steps
            .iter()
            .find(|native| native.step_id == step.step_id && native.run_id == step.run_id)
            .ok_or_else(|| invalid())?;
        if !state.sources.iter().any(|source| {
            source.step.step_id == native.step_id
                && adam_workflow::store::session_value_identity(input)
                    .ok()
                    .as_ref()
                    == Some(&source.proof.input)
        }) || native.attempt != step.attempt
            || native.status != adam_workflow::StepStatus::Running
        {
            return Err(invalid());
        }
        let mut ordinal = 0;
        // A baseline alone cannot prove absence of old, suppressed provider introductions.
        // Start coverage only before the first actual native turnStep can emit a call.
        if !NativeCallProjection::fold(&state)?.covered()
            && step.attempt == 1
            && state
                .steps
                .iter()
                .filter(|native| native.step_name == "turnStep")
                .count()
                == 1
            && state
                .events
                .iter()
                .find(|event| {
                    matches!(&event.data,
                adam_workflow::EventData::StepCreated { step_name, .. } if step_name == "turnStep")
                })
                .is_some_and(|event| event.correlation_id.as_deref() == Some(step.step_id.as_str()))
            && state
                .provider_call_prefix_complete(step.engine.store())
                .await?
        {
            publish_known(
                step,
                input,
                0,
                SessionTerminalDelta::default(),
                Vec::new(),
                Vec::new(),
                SourceDetail::CallCoverage {
                    owner: ProviderCallOwner {
                        run_id: step.run_id.clone(),
                        step_id: step.step_id.clone(),
                        attempt: step.attempt,
                    },
                },
                Vec::new(),
                Known {
                    loaded: Some(&state),
                    checked: Some(&checked),
                },
            )
            .await?
            .ok_or_else(|| invalid())?;
            ordinal = 1;
            state = DeliveryState::load_in_step(store, &step.run_id, Some(&checked))
                .await?
                .ok_or_else(|| invalid())?;
        }
        state
            .include_held_answers(step.engine.store(), held)
            .await?;
        let provider_available = NativeCallProjection::fold(&state)?.covered()
            && state
                .provider_call_prefix_complete(step.engine.store())
                .await?;
        let owner_turn = state
            .terminal
            .turns
            .iter()
            .find(|turn| !turn.settled)
            .map(|turn| turn.turn_id.clone());
        Ok(Some(Self(std::sync::Arc::new(CaptureInner {
            step: step.clone(),
            input: input.clone(),
            state,
            ordinal: tokio::sync::Mutex::new(ordinal),
            checked,
            owner_turn: parking_lot::Mutex::new(owner_turn),
            provider_available,
            provider_emitter: parking_lot::Mutex::new(None),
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

    pub(super) fn native_consume_deliveries<'a>(
        &'a self,
        content: &'a [SessionDeliveryContent],
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        Box::pin(async move {
            self.ensure_live()
                .map_err(|error| self.harness_failure(error))?;
            if content.is_empty() {
                return Ok(());
            }
            let original =
                super::turn_step_codec::input_descriptor(&self.0.input).map_err(|_| {
                    adam_harness::HarnessError::message("Invalid native consumption source.")
                })?;
            let mut origins = Vec::new();
            for item in content {
                adam_protocol::validate_session_history(
                    item.history.as_deref().unwrap_or_default(),
                )
                .map_err(|error| adam_harness::HarnessError::message(error.to_string()))?;
                let origin = original
                    .input
                    .as_ref()
                    .and_then(|input| {
                        input.delivery_origins.iter().find(|origin| {
                            origin.event_id == item.source_event_id
                                && origin.payload_index == item.payload_index
                        })
                    })
                    .ok_or_else(|| {
                        adam_harness::HarnessError::message(
                            "Adapted delivery has no source in the owning native step.",
                        )
                    })?;
                if origins.contains(origin) {
                    return Err(adam_harness::HarnessError::message(
                        "Duplicate native consumption source.",
                    ));
                }
                origins.push(origin.clone());
            }
            let capture = self.clone();
            let content = content.to_vec();
            let handle = tokio::spawn(async move {
                let mut ordinal = capture.0.ordinal.lock().await;
                begin_step(
                    &capture.0.step,
                    &capture.0.input,
                    &origins,
                    true,
                    &content,
                    *ordinal,
                    &capture.0.checked,
                )
                .await?;
                *ordinal += 1;
                let state = capture.state().await?;
                *capture.0.owner_turn.lock() = state
                    .terminal
                    .turns
                    .iter()
                    .find(|turn| !turn.settled)
                    .map(|turn| turn.turn_id.clone());
                Ok(())
            });
            // The same physical-write guard freezes a dropped/uncertain append before retry.
            self.observe_provider_task(handle, true).await
        })
    }
    pub(crate) fn harness_failure(
        &self,
        error: crate::error::SessionError,
    ) -> adam_harness::HarnessError {
        adam_harness::HarnessError::SessionStreamWrite(
            retain_failure(&self.0.failure, error).writer,
        )
    }

    pub(super) fn native_provider_available(&self) -> bool {
        self.0.provider_available
    }

    pub(super) fn native_provider_owner(&self) -> ProviderCallOwner {
        ProviderCallOwner {
            run_id: self.0.step.run_id.clone(),
            step_id: self.0.step.step_id.clone(),
            attempt: self.0.step.attempt,
        }
    }

    pub(super) fn native_mint_provider(
        &self,
        source: ProviderCallSource,
    ) -> adam_harness::HarnessResult<ProviderCallDescriptor> {
        self.ensure_live()
            .map_err(|error| self.harness_failure(error))?;
        if !self.native_provider_available() {
            return Err(adam_harness::HarnessError::message(
                "Native provider-call publication is unavailable.",
            ));
        }
        // The descriptor carries data, not authority. The physical append rechecks it against
        // the actual publisher and original event under the publication lock and native fence.
        Ok(ProviderCallDescriptor::from_native(
            source,
            self.native_provider_owner(),
        ))
    }

    /// The session's current state, with the records this step has not checked yet.
    async fn state(&self) -> SessionResult<DeliveryState> {
        let step = &self.0.step;
        DeliveryState::load_in_step(step.engine.store(), &step.run_id, Some(&self.0.checked))
            .await?
            .ok_or_else(|| invalid())
    }

    /// Saves one publication of this step. The caller holds the `ordinal` lock, and passes the
    /// state it has just loaded to decide what it saves, if it needed one.
    async fn save(
        &self,
        loaded: Option<&DeliveryState>,
        ordinal: u64,
        delta: SessionTerminalDelta,
        facts: Vec<JsonValue>,
        detail: SourceDetail,
        extra: Vec<PublicationAppend>,
    ) -> SessionResult<Option<PublicationReceipt>> {
        publish_known(
            &self.0.step,
            &self.0.input,
            ordinal,
            delta,
            facts,
            Vec::new(),
            detail,
            extra,
            Known {
                loaded,
                checked: Some(&self.0.checked),
            },
        )
        .await
    }

    async fn provider_state(&self) -> SessionResult<DeliveryState> {
        self.ensure_live()?;
        let writer = self.0.step.writable(Some(SESSION_LINES_STREAM))?;
        writer.write_many(Vec::new()).await?;
        let state = self.state().await?;
        writer.write_many(Vec::new()).await?;
        Ok(state)
    }

    pub(super) fn native_lookup_provider<'a>(
        &'a self,
        call_id: &'a str,
        parent: Option<&'a str>,
        tool: &'a str,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<ProviderCallLookup>> {
        let capture = self.clone();
        let (call_id, parent, tool) = (
            call_id.to_owned(),
            parent.map(str::to_owned),
            tool.to_owned(),
        );
        Box::pin(async move {
            if !self.native_provider_available() {
                return Ok(ProviderCallLookup::Unavailable);
            }
            self.ensure_live()
                .map_err(|error| self.harness_failure(error))?;
            let handle = tokio::spawn(async move {
                let state = capture.provider_state().await?;
                if !state
                    .provider_call_prefix_complete(capture.0.step.engine.store())
                    .await?
                {
                    return Ok(ProviderCallLookup::Unavailable);
                }
                NativeCallProjection::lookup_current(
                    &state,
                    capture.0.step.engine().store(),
                    &call_id,
                    parent.as_deref(),
                    &tool,
                )
                .await
            });
            self.observe_provider_task(handle, false).await
        })
    }

    // Reuse the narrow publication task boundary outside the large Harness poll stack.
    // Pure reads abort without inventing write uncertainty; actual writes freeze before abort.
    fn observe_provider_task<T: Send + 'static>(
        &self,
        handle: tokio::task::JoinHandle<SessionResult<T>>,
        physical_write: bool,
    ) -> futures::future::BoxFuture<'_, adam_harness::HarnessResult<T>> {
        Box::pin(async move {
            let mut task = PublicationTask {
                failure: physical_write.then_some(&self.0.failure),
                handle,
                armed: true,
            };
            let result = (&mut task.handle).await;
            task.armed = false;
            let result = match result {
                Ok(result) => result.map_err(|error| {
                    if physical_write || error.is_execution_ownership_lost() {
                        self.harness_failure(error)
                    } else {
                        adam_harness::HarnessError::message(error.to_string())
                    }
                })?,
                Err(error) => {
                    return Err(if physical_write {
                        self.harness_failure(crate::error::SessionError::Other(Box::new(error)))
                    } else {
                        adam_harness::HarnessError::message(error.to_string())
                    });
                }
            };
            self.ensure_live()
                .map_err(|error| self.harness_failure(error))?;
            Ok(result)
        })
    }

    pub(super) fn native_bind_provider(
        &self,
        emitter: WeakProviderCallEmitFn,
    ) -> adam_harness::HarnessResult<()> {
        self.ensure_live()
            .map_err(|error| self.harness_failure(error))?;
        if !self.native_provider_available() || emitter.strong_count() == 0 {
            return Err(adam_harness::HarnessError::message(
                "Native provider-call publication is unavailable.",
            ));
        }
        *self.0.provider_emitter.lock() = Some(emitter);
        Ok(())
    }

    pub(super) fn native_emit_provider(
        &self,
        descriptors: Vec<ProviderCallDescriptor>,
        event: adam_protocol::StreamEventBody,
        messages: Option<Vec<adam_protocol::ModelMessage>>,
    ) -> futures::future::BoxFuture<'static, adam_harness::HarnessResult<()>> {
        let emitter = self
            .0
            .provider_emitter
            .lock()
            .as_ref()
            .and_then(|weak| weak.upgrade());
        match (self.ensure_live(), emitter) {
            (Ok(()), Some(emitter)) => emitter(descriptors, event, messages),
            (Err(error), _) => {
                let error = self.harness_failure(error);
                Box::pin(async move { Err(error) })
            }
            _ => Box::pin(async {
                Err(adam_harness::HarnessError::message(
                    "Native provider-call dispatch is unavailable.",
                ))
            }),
        }
    }

    pub(super) fn native_abandoned_calls<'a>(
        &'a self,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<Vec<ProviderCallDescriptor>>>
    {
        let capture = self.clone();
        Box::pin(async move {
            if !self.native_provider_available() {
                return Ok(Vec::new());
            }
            self.ensure_live()
                .map_err(|error| self.harness_failure(error))?;
            let handle = tokio::spawn(async move {
                let state = capture.provider_state().await?;
                if !state
                    .provider_call_prefix_complete(capture.0.step.engine.store())
                    .await?
                {
                    return Err(invalid());
                }
                NativeCallProjection::fold(&state)?
                    .abandoned(&state, &capture.native_provider_owner())
            });
            self.observe_provider_task(handle, false).await
        })
    }

    pub(super) fn native_publish_call<'a>(
        &'a self,
        descriptors: &'a [ProviderCallDescriptor],
        original: &'a adam_protocol::StreamEventBody,
        normalized: Option<&'a adam_protocol::StreamEvent>,
        bytes: Option<Bytes>,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<Option<ProviderCallCommit>>>
    {
        let Some(original) = NativeCallEvent::from_event(original) else {
            return Box::pin(async { Ok(None) });
        };
        if !self.native_provider_available() {
            return Box::pin(async { Ok(None) });
        }
        if adam_workflow::body_guard::in_workflow_body_poll() {
            let error = self.harness_failure(crate::error::SessionError::message(
                "Native Session publication must run inside a durable step.",
            ));
            return Box::pin(async move { Err(error) });
        }
        let capture = self.clone();
        let binding = NativeCallBinding {
            provider: descriptors
                .iter()
                .map(|descriptor| NativeProviderCall {
                    source: descriptor.source().clone(),
                    owner: descriptor.owner().clone(),
                })
                .collect(),
            original,
        };
        let normalized = normalized.cloned();
        Box::pin(async move {
            self.ensure_live()
                .map_err(|error| self.harness_failure(error))?;
            let mut task = PublicationTask {
                failure: Some(&self.0.failure),
                handle: tokio::spawn(async move {
                    capture.publish_call(binding, normalized, bytes).await
                }),
                armed: true,
            };
            let result = (&mut task.handle).await;
            task.armed = false;
            let commit = match result {
                Ok(result) => result.map_err(|error| self.harness_failure(error))?,
                Err(error) => {
                    return Err(
                        self.harness_failure(crate::error::SessionError::Other(Box::new(error)))
                    );
                }
            };
            self.ensure_live()
                .map_err(|error| self.harness_failure(error))?;
            Ok(Some(commit))
        })
    }

    async fn publish_call(
        &self,
        calls: NativeCallBinding,
        normalized: Option<adam_protocol::StreamEvent>,
        bytes: Option<Bytes>,
    ) -> SessionResult<ProviderCallCommit> {
        if adam_workflow::body_guard::in_workflow_body_poll() {
            return Err(invalid());
        }
        let mut ordinal = self.0.ordinal.lock().await;
        let state = self.provider_state().await?;
        if !state
            .provider_call_prefix_complete(self.0.step.engine.store())
            .await?
        {
            return Err(invalid());
        }
        let owner = self.native_provider_owner();
        NativeCallProjection::validate_current(
            &state,
            self.0.step.engine().store(),
            &owner,
            &calls,
            normalized.as_ref(),
        )
        .await?;
        let (detail, extra) = match (normalized, bytes) {
            (Some(event), Some(bytes))
                if adam_protocol::encode_message_stream_event(&event) == bytes =>
            {
                (
                    SourceDetail::Normalized {
                        event: Box::new(event),
                        calls: Some(Box::new(calls)),
                        owner_turn: state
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
            }
            (None, None) => (
                SourceDetail::CallSuppressed {
                    calls: Box::new(calls),
                },
                Vec::new(),
            ),
            _ => return Err(invalid()),
        };
        let receipt = self
            .save(
                Some(&state),
                *ordinal,
                SessionTerminalDelta::default(),
                Vec::new(),
                detail,
                extra,
            )
            .await?
            .ok_or_else(|| invalid())?;
        let commit = ProviderCallCommit {
            owner,
            ordinal: *ordinal,
            position: receipt
                .ranges
                .iter()
                .find(|range| range.name == "default")
                .map(|range| range.first_index),
        };
        *ordinal += 1;
        Ok(commit)
    }

    pub(super) fn native_ack_call<'a>(
        &'a self,
        commit: ProviderCallCommit,
    ) -> futures::future::BoxFuture<'a, adam_harness::HarnessResult<()>> {
        let capture = self.clone();
        Box::pin(async move {
            self.ensure_live()
                .map_err(|error| self.harness_failure(error))?;
            self.observe_provider_task(
                tokio::spawn(async move { capture.ack_call(commit).await }),
                true,
            )
            .await
        })
    }

    async fn ack_call(&self, commit: ProviderCallCommit) -> SessionResult<()> {
        let mut ordinal = self.0.ordinal.lock().await;
        let state = self.provider_state().await?;
        if commit.owner != self.native_provider_owner() {
            return Err(invalid());
        }
        let record = self
            .0
            .step
            .engine()
            .store()
            .session_publication(
                &self.0.step.run_id,
                &PublicationKey {
                    step_id: commit.owner.step_id.clone(),
                    attempt: Some(commit.owner.attempt),
                    ordinal: commit.ordinal,
                },
            )
            .await?
            .ok_or_else(|| invalid())?;
        let binding: SourceBinding = serde_json::from_slice(&record.binding)?;
        if !matches!(
            &binding.detail,
            SourceDetail::Normalized { calls: Some(_), .. } | SourceDetail::CallSuppressed { .. }
        ) || record.receipt.committed_attempt != commit.owner.attempt
            || record
                .receipt
                .ranges
                .iter()
                .find(|range| range.name == "default")
                .map(|range| range.first_index)
                != commit.position
        {
            return Err(invalid());
        }
        if NativeCallProjection::fold(&state)?.acknowledged(&commit.owner, commit.ordinal)? {
            return Ok(());
        }
        self.save(
            Some(&state),
            *ordinal,
            SessionTerminalDelta::default(),
            Vec::new(),
            SourceDetail::CallAcknowledged {
                owner: commit.owner,
                ordinal: commit.ordinal,
            },
            Vec::new(),
        )
        .await?
        .ok_or_else(|| invalid())?;
        *ordinal += 1;
        Ok(())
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
            failure: Some(&self.0.failure),
            handle: tokio::spawn(Box::pin(async move {
                normalized_publication_body(capture, event, bytes).await
            })),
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
        let owner_turn = self.0.owner_turn.lock().clone();
        let receipt = self
            .save(
                None,
                *ordinal,
                SessionTerminalDelta::default(),
                Vec::new(),
                SourceDetail::Normalized {
                    event: Box::new(event.clone()),
                    calls: None,
                    owner_turn,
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
                self.save(
                    None,
                    *ordinal,
                    SessionTerminalDelta::default(),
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
                self.save(
                    None,
                    *ordinal,
                    SessionTerminalDelta::default(),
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
                self.save(
                    None,
                    *ordinal,
                    SessionTerminalDelta::default(),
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
/// Saves what the start of a step changes. Returns the state it loaded when nothing changed.
pub(crate) async fn begin_step(
    step: &StepCtx,
    input: &JsonValue,
    origins: &[super::delivery_state::DeliveryOrigin],
    consume: bool,
    content: &[SessionDeliveryContent],
    ordinal: u64,
    checked: &CheckedRecords,
) -> SessionResult<Option<DeliveryState>> {
    let store = step.engine.store();
    let Some(state) = DeliveryState::load_in_step(store, &step.run_id, Some(checked)).await? else {
        return Ok(None);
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
    let mut content_by_delivery = std::collections::BTreeMap::new();
    for item in content {
        let origin = origins
            .iter()
            .find(|origin| {
                origin.event_id == item.source_event_id
                    && origin.payload_index == item.payload_index
            })
            .ok_or_else(|| invalid())?;
        let id = state
            .origin_ids(std::slice::from_ref(origin))?
            .into_iter()
            .next()
            .ok_or_else(|| invalid())?;
        if content_by_delivery.insert(id, item).is_some() {
            return Err(invalid());
        }
    }
    let ids = state.origin_ids(origins)?;
    for id in ids {
        let delivery = state
            .terminal
            .deliveries
            .iter()
            .find(|delivery| delivery.delivery_id == id)
            .ok_or_else(|| invalid())?;
        if !delivery.admitted {
            delta.admitted.push(id.clone());
            facts.push(admission_fact(&state, delivery)?);
        }
        if consume && delivery.consumed_turn.is_none() && delivery.settlement.is_none() {
            delta
                .consumed
                .push(adam_workflow::store::SessionDeliveryConsumption {
                    delivery_id: id.clone(),
                    turn_id: owner_turn.clone(),
                });
            let retained = content_by_delivery.get(&id);
            let parts = retained
                .map(|content| content.parts.as_slice())
                .unwrap_or_default();
            let mut data = serde_json::json!({"deliveryId":id,"turnId":owner_turn,"parts":parts});
            if let Some(history) = retained
                .and_then(|content| content.history.as_ref())
                .filter(|history| !history.is_empty())
            {
                data["history"] = serde_json::to_value(history)?;
            }
            facts.push(fact("delivery.consumed", data, Some(&owner_turn))?);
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
        let original = super::turn_step_codec::input_descriptor(input)?;
        let follows = if original.history_messages == 0 {
            None
        } else {
            state
                .terminal
                .turns
                .last()
                .map(|turn| turn.turn_id.as_str())
        };
        let position = facts
            .iter()
            .position(|fact| fact["type"] == "delivery.consumed")
            .ok_or_else(|| invalid())?;
        facts.insert(position, fact(
            "turn.started",
            serde_json::json!({"turnId":owner_turn,"cause":{"deliveryId":delta.consumed.first().ok_or_else(|| invalid())?.delivery_id},"follows":follows}),
            Some(&owner_turn),
        )?);
    }
    if facts.is_empty() {
        return Ok(Some(state));
    }
    publish_known(
        step,
        input,
        ordinal,
        delta,
        facts,
        Vec::new(),
        SourceDetail::Transition,
        Vec::new(),
        Known {
            loaded: Some(&state),
            checked: Some(checked),
        },
    )
    .await?;
    Ok(None)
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

struct PublicationTask<'a, T = u64> {
    failure: Option<&'a parking_lot::Mutex<Option<FrozenPublicationFailure>>>,
    handle: tokio::task::JoinHandle<SessionResult<T>>,
    armed: bool,
}

impl<T> Drop for PublicationTask<'_, T> {
    fn drop(&mut self) {
        if self.armed {
            // Abort requests cancellation, not rollback: a native commit or its ACK may race it.
            // Freeze the attempt before requesting abort so no later publication can succeed.
            if let Some(failure) = self.failure {
                freeze_failure(
                    failure,
                    crate::error::SessionError::message(
                        "The native Session publication outcome was not observed.",
                    ),
                );
            }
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

pub(crate) fn is_confirmed_publication_rollback(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if let Some(PublicationFailure(original)) = error.downcast_ref::<PublicationFailure>() {
            return matches!(original.as_ref(), crate::error::SessionError::Other(inner)
                if matches!(inner.downcast_ref::<adam_workflow::WorldError>(),
                    Some(adam_workflow::WorldError::PublicationWriteNotCommitted(_))));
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
        .ok_or_else(|| invalid())?;
    let adam_workflow::EventData::HookReceived { payload, .. } = &event.data else {
        return Err(invalid());
    };
    let control =
        adam_protocol::session::unsupported_session_control(payload).ok_or_else(|| invalid())?;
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
    output.as_bool().ok_or_else(|| invalid())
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
mod repeated_save_tests {
    use super::still_holds;
    use adam_workflow::store::{
        SessionTerminalDelivery, SessionTerminalInteraction, SessionTerminalState,
        SessionTerminalTurn,
    };

    fn delivery(id: &str) -> SessionTerminalDelivery {
        SessionTerminalDelivery {
            delivery_id: id.into(),
            sources: Vec::new(),
            principal: None,
            kind: adam_workflow::SessionProjectionKind::Send,
            channel: None,
            admitted: true,
            consumed_turn: Some("turn".into()),
            settlement: None,
        }
    }

    fn turn(id: &str, settled: bool) -> SessionTerminalTurn {
        SessionTerminalTurn {
            turn_id: id.into(),
            settled,
        }
    }

    fn decided() -> SessionTerminalState {
        SessionTerminalState {
            schema: 1,
            session_run_id: "run".into(),
            run_created_event_id: "created".into(),
            started: true,
            closed: false,
            deliveries: vec![delivery("first")],
            turns: vec![turn("turn", false)],
            interactions: vec![SessionTerminalInteraction {
                interaction_id: "question".into(),
                turn_id: "turn".into(),
                task_id: None,
                settled: false,
            }],
            ready: None,
            private_tail: 7,
        }
    }

    #[test]
    fn a_save_is_repeated_only_while_what_was_open_is_still_open() {
        let unchanged = SessionTerminalState {
            private_tail: 9,
            deliveries: vec![delivery("first"), delivery("sent meanwhile")],
            turns: vec![turn("an old one", true), turn("turn", false)],
            ..decided()
        };
        assert!(still_holds(&decided(), &unchanged));

        let turn_ended = SessionTerminalState {
            turns: vec![turn("turn", true)],
            ..decided()
        };
        let another_turn = SessionTerminalState {
            turns: vec![turn("turn", false), turn("another", false)],
            ..decided()
        };
        let question_answered = SessionTerminalState {
            interactions: Vec::new(),
            ..decided()
        };
        let message_settled = SessionTerminalState {
            deliveries: Vec::new(),
            ..decided()
        };
        let closed = SessionTerminalState {
            closed: true,
            ..decided()
        };
        for now in [
            turn_ended,
            another_turn,
            question_answered,
            message_settled,
            closed,
        ] {
            assert!(!still_holds(&decided(), &now), "{now:?}");
        }
    }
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

    #[test]
    fn only_confirmed_original_publication_rollback_is_retryable() {
        let failure = Mutex::new(None);
        let error = freeze_failure(
            &failure,
            adam_workflow::WorldError::PublicationWriteNotCommitted("actual rollback".into())
                .into(),
        );
        assert!(super::is_confirmed_publication_rollback(&error));
        let retained = super::retain_failure(&failure, SessionError::message("later report"));
        let wrapped = SessionError::from(adam_harness::HarnessError::SessionStreamWrite(
            retained.writer,
        ));
        assert!(super::is_confirmed_publication_rollback(&wrapped));
        let bare = SessionError::from(adam_workflow::WorldError::PublicationWriteNotCommitted(
            "not a publisher".into(),
        ));
        assert!(!super::is_confirmed_publication_rollback(&bare));
    }

    #[test]
    fn source_refusal_and_uncertain_outcome_cannot_be_promoted_by_later_io() {
        for original in [
            SessionError::from(adam_workflow::WorldError::Storage("binding refusal".into())),
            SessionError::from(adam_workflow::WorldError::InvalidRequest(
                "invalid source".into(),
            )),
            SessionError::from(adam_workflow::WorldError::ExecutionOwnershipLost),
            SessionError::message("publication outcome was not observed"),
        ] {
            let failure = Mutex::new(None);
            let first = freeze_failure(&failure, original);
            let later = freeze_failure(
                &failure,
                adam_workflow::WorldError::PublicationWriteNotCommitted("later write".into())
                    .into(),
            );
            assert_eq!(first.to_string(), later.to_string());
            assert!(!super::is_confirmed_publication_rollback(&first));
            assert!(!super::is_confirmed_publication_rollback(&later));
        }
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
            std::future::pending::<crate::error::SessionResult<u64>>().await
        });
        ready.await.unwrap();
        let task = PublicationTask {
            failure: Some(&failure),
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
