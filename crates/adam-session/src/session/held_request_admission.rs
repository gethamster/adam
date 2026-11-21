//! Native publication/arrival positions for queued text. None of these facts grants consent.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use adam_context::ContextReaderExt;
use adam_harness::types::HarnessSession;
use adam_protocol::StreamEventBody;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::error::{SessionError, SessionResult};

const KEY: &str = "eve.runtime.heldRequestAdmission";

/// Actual HookReceived position in this owning workflow; never decoded from delivery JSON.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct InboxPosition {
    session_id: String,
    run_id: String,
    slot: u64,
}
impl InboxPosition {
    pub(crate) fn from_received(
        session_id: String,
        run_id: String,
        event_id: &str,
    ) -> Option<Self> {
        Some(Self::cut(
            session_id,
            run_id,
            adam_workflow::event_id_to_slot(event_id).filter(|slot| *slot > 0)?,
        ))
    }
    pub(crate) fn cut(session_id: String, run_id: String, slot: u64) -> Self {
        Self {
            session_id,
            run_id,
            slot,
        }
    }
    fn after(&self, cut: &Self) -> bool {
        self.session_id == cut.session_id && self.run_id == cut.run_id && self.slot > cut.slot
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Publication {
    position: Option<InboxPosition>,
}
type Publications = BTreeMap<String, Publication>;

struct Attempt {
    event: StreamEventBody,
    publication: Publication,
}
#[derive(Default)]
struct Recorder {
    sealed: bool,
    committed: Vec<Attempt>,
    published: Vec<StreamEventBody>,
}

/// Exact native step's recorder. It cannot be constructed from authored JSON or restored data.
#[doc(hidden)]
#[derive(Clone)]
pub struct HeldRequestAdmission {
    session_id: String,
    engine: Arc<adam_workflow::Engine>,
    run_id: String,
    recorder: Arc<Mutex<Recorder>>,
}
adam_context::context_key!(transient pub(crate) static RECORDER: HeldRequestAdmission = "eve.internal.heldRequestAdmission");
tokio::task_local! { static PUBLICATION_RECORDER: HeldRequestAdmission; }

impl HeldRequestAdmission {
    pub(crate) fn new(session_id: String, step: &adam_workflow::StepCtx) -> Self {
        Self {
            session_id,
            engine: step.engine().clone(),
            run_id: step.run_id.clone(),
            recorder: Arc::default(),
        }
    }
    pub(crate) async fn reserve(
        &self,
        event: &StreamEventBody,
    ) -> adam_harness::HarnessResult<Option<Reservation>> {
        if self.recorder.lock().sealed
            || !matches!(
                event,
                StreamEventBody::InputRequested(_)
                    | StreamEventBody::AuthorizationRequired(_)
                    | StreamEventBody::InputResolved(_)
            )
        {
            return Ok(None);
        }
        // Atomic committed log length covers ACKed HookReceived events even when the async
        // pump has not read them yet. A pumped-only maximum would falsely make those fresh.
        let run = self
            .engine
            .get_run(&self.run_id)
            .get()
            .await
            .map_err(|e| adam_harness::HarnessError::from_box(Box::new(e)))?;
        if run.run_id != self.run_id {
            return Err(adam_harness::HarnessError::message(
                "The held request admission run does not match.",
            ));
        }
        let position = InboxPosition::cut(
            self.session_id.clone(),
            self.run_id.clone(),
            run.event_count,
        );
        Ok(Some(Reservation(Attempt {
            event: event.clone(),
            publication: Publication {
                position: Some(position),
            },
        })))
    }
    pub(crate) fn commit(&self, reservation: Option<Reservation>, event: &StreamEventBody) {
        let Some(Reservation(attempt)) = reservation else {
            return;
        };
        // A changed public event cannot retarget the private reservation. Original emitted
        // descriptors are checked again against the actual returned native pending owner.
        let (Ok(expected), Ok(actual)) = (
            serde_json::to_value(&attempt.event),
            serde_json::to_value(event),
        ) else {
            return;
        };
        if expected != actual {
            return;
        }
        let mut recorder = self.recorder.lock();
        if !recorder.sealed {
            recorder.published.push(attempt.event.clone());
            recorder.committed.push(attempt);
        }
    }
    /// Seal before folding: a detached/late callback can never update this or a later step.
    pub(crate) fn fold(&self, session: &HarnessSession) -> SessionResult<HarnessSession> {
        let attempts = {
            let mut recorder = self.recorder.lock();
            recorder.sealed = true;
            std::mem::take(&mut recorder.committed)
        };
        if session.session_id != self.session_id {
            return Err(unavailable());
        }
        // Unknown native ownership cannot grant freshness, but must not abort an otherwise
        // verified explicit response because an unrelated proxy/legacy row is unavailable.
        let Ok(live) = adam_harness::prompt_selection::live_request_publication_owners(session)
        else {
            return Ok(session.clone());
        };
        if live.is_empty() {
            return Ok(session.without_state_entry(KEY));
        }
        let Ok(mut saved) = read(session) else {
            return Ok(session.clone());
        };
        saved.retain(|owner, _| live.contains(owner));
        for attempt in attempts {
            let Ok(owners) =
                adam_harness::prompt_selection::published_request_owners(session, &attempt.event)
            else {
                continue;
            };
            for owner in owners {
                // Repeated publication/callback/replay cannot move the first visibility cut.
                saved
                    .entry(owner)
                    .or_insert_with(|| attempt.publication.clone());
            }
        }
        write(session, saved)
    }
    pub(crate) fn guard(&self) -> RecorderGuard {
        RecorderGuard(self.clone())
    }
    /// Captures only descriptors ACKed by this native publisher and retained by its own
    /// resulting checkpoint. It cannot be recreated from a public stream or old state alone.
    pub(crate) fn relay_admission(
        &self,
        original: &crate::durable_session_store::DurableSessionState,
        transition: &crate::child_session_runtime::SessionStateTransition,
    ) -> SessionResult<Option<crate::child_session_runtime::NativeRelayAdmission>> {
        let events = {
            let mut recorder = self.recorder.lock();
            recorder.sealed = true;
            recorder.published.clone()
        };
        let state = transition.session_state.as_ref().unwrap_or(original);
        if original.session_id != self.session_id || state.session_id != self.session_id {
            return Err(unavailable());
        }
        let parent_turn_id = if !original.emission_state.turn_id.is_empty()
            && original.emission_state.turn_id == state.emission_state.turn_id
        {
            original.emission_state.turn_id.clone()
        } else {
            String::new()
        };
        let native = HarnessSession {
            session_id: state.session_id.clone(),
            state: state.session_state().cloned(),
            ..Default::default()
        };
        let original_native = HarnessSession {
            session_id: original.session_id.clone(),
            state: original.session_state().cloned(),
            ..Default::default()
        };
        let mut requests = Vec::new();
        let mut resolutions = Vec::new();
        for event in events {
            match event {
                StreamEventBody::InputRequested(data) => {
                    for request in data.requests {
                        let routes = adam_harness::proxy_input_requests::get_proxy_input_requests(
                            state.session_state(),
                        );
                        if !routes.get(&request.request_id).is_some_and(|route| {
                            route.request_owner.is_some() && route.remote_interaction.is_none()
                        }) {
                            continue;
                        }
                        if adam_harness::clear_context::verified_proxy_event_if_recorded(
                            state.session_state(),
                            &request.request_id,
                        )?
                        .is_none()
                        {
                            continue;
                        }
                        let descriptor =
                            crate::child_session_runtime::NativeRelayRequest::retained(
                                &native,
                                &request.request_id,
                            )?;
                        if descriptor.request != request {
                            return Err(unavailable());
                        }
                        if !requests.contains(&descriptor) {
                            requests.push(descriptor);
                        }
                    }
                }
                StreamEventBody::InputResolved(data) => {
                    for resolution in data.resolutions {
                        let routes = adam_harness::proxy_input_requests::get_proxy_input_requests(
                            original.session_state(),
                        );
                        if !routes.get(&resolution.request_id).is_some_and(|route| {
                            route.request_owner.is_some() && route.remote_interaction.is_none()
                        }) {
                            continue;
                        }
                        if adam_harness::clear_context::verified_proxy_event_if_recorded(
                            original.session_state(),
                            &resolution.request_id,
                        )?
                        .is_none()
                        {
                            continue;
                        }
                        let descriptor =
                            crate::child_session_runtime::NativeRelayRequest::retained(
                                &original_native,
                                &resolution.request_id,
                            )?;
                        if descriptor.request.kind != resolution.kind
                            || descriptor.event.sequence != data.sequence
                            || descriptor.event.step_index != data.step_index
                            || descriptor.event.turn_id != data.turn_id
                            || (resolution.kind == adam_protocol::InputRequestKind::ToolApproval
                                && resolution.outcome
                                    != adam_protocol::InputResolutionOutcome::Ignored)
                        {
                            return Err(unavailable());
                        }
                        resolutions.push(crate::child_session_runtime::NativeRelayResolution {
                            request: descriptor,
                            outcome: resolution.outcome,
                            response: resolution.response,
                        });
                    }
                }
                _ => {}
            }
        }
        Ok((!requests.is_empty() || !resolutions.is_empty()).then(|| {
            crate::child_session_runtime::NativeRelayAdmission {
                session_id: self.session_id.clone(),
                parent_turn_id,
                requests,
                resolutions,
            }
        }))
    }

    pub(crate) async fn scope<T>(&self, future: impl std::future::Future<Output = T>) -> T {
        PUBLICATION_RECORDER.scope(self.clone(), future).await
    }
    pub(crate) fn fold_transition(
        &self,
        transition: crate::child_session_runtime::SessionStateTransition,
    ) -> SessionResult<crate::child_session_runtime::SessionStateTransition> {
        let Some(state) = &transition.session_state else {
            return Ok(transition);
        };
        let durable = crate::durable_session_store::read_durable_session(state)?;
        let folded = self.fold(&HarnessSession {
            session_id: durable.session_id.clone(),
            state: durable.state.clone(),
            ..Default::default()
        })?;
        let state = crate::durable_session_store::replace_durable_session_snapshot(
            state,
            &crate::durable_session_store::DurableSession {
                state: folded.state,
                ..durable
            },
        );
        Ok(crate::child_session_runtime::SessionStateTransition {
            session_state: Some(state),
            ..transition
        })
    }
}
pub(crate) struct RecorderGuard(HeldRequestAdmission);
impl Drop for RecorderGuard {
    fn drop(&mut self) {
        self.0.recorder.lock().sealed = true;
    }
}
pub(crate) struct Reservation(Attempt);
pub(crate) fn current(
    ctx: &adam_context::SharedContext,
    session_id: &str,
    run_id: &str,
) -> Option<HeldRequestAdmission> {
    PUBLICATION_RECORDER
        .try_with(|recorder| {
            (recorder.session_id == session_id && recorder.run_id == run_id)
                .then(|| recorder.clone())
        })
        .ok()
        .flatten()
        .or_else(|| {
            ctx.lock()
                .get(&RECORDER)
                .filter(|recorder| recorder.session_id == session_id && recorder.run_id == run_id)
                .cloned()
        })
}
fn read(session: &HarnessSession) -> SessionResult<Publications> {
    session
        .state_value(KEY)
        .map(|v| serde_json::from_value(v.clone()).map_err(|_| unavailable()))
        .transpose()
        .map(Option::unwrap_or_default)
}
fn write(session: &HarnessSession, saved: Publications) -> SessionResult<HarnessSession> {
    if saved.is_empty() {
        Ok(session.without_state_entry(KEY))
    } else {
        Ok(session.with_state_entry(KEY, serde_json::to_value(saved).map_err(|_| unavailable())?))
    }
}
fn unavailable() -> SessionError {
    SessionError::message("The held request admission owner is unavailable.")
}

/// Verifies selected question publication owners against the actual owning Session run.
///
/// The caller selects the current live question and compares its owner claims first. This
/// read-only check cannot grant authority from a serialized session id or repair unknown cuts.
pub(crate) fn question_owners_verified(
    session: &HarnessSession,
    owners: &[String],
    native_run_id: &str,
) -> bool {
    request_owners_verified(session, owners, native_run_id)
}

/// Verifies every selected local request publication against the actual owning Session run.
/// The caller must first select its exact current request kind and descriptor; these saved cuts
/// cannot establish a request owner by themselves or repair an unknown publication.
pub(crate) fn request_owners_verified(
    session: &HarnessSession,
    owners: &[String],
    native_run_id: &str,
) -> bool {
    if native_run_id.trim().is_empty() || session.session_id != native_run_id || owners.is_empty() {
        return false;
    }
    let Ok(saved) = read(session) else {
        return false;
    };
    let mut selected = BTreeSet::new();
    owners.iter().all(|owner| {
        if owner.trim().is_empty() || !selected.insert(owner) {
            return false;
        }
        saved
            .get(owner)
            .and_then(|publication| publication.position.as_ref())
            .is_some_and(|position| {
                position.session_id == native_run_id && position.run_id == native_run_id
            })
    })
}

/// Only an actual later native delivery may use Queue text to answer/steer a live hold.
/// Unknown data never means a fresh delivery; explicit responses and controls stay independent.
#[derive(Clone, Debug, Default)]
pub(crate) enum HeldAdmission {
    #[default]
    None,
    Unknown,
    Bound(Vec<InboxPosition>),
}
impl HeldAdmission {
    pub(crate) fn for_session(session: &HarnessSession) -> Self {
        let Ok(owners) = adam_harness::prompt_selection::held_request_owners(session) else {
            return Self::Unknown;
        };
        if owners.is_empty() {
            if !adam_harness::emission_state::is_harness_between_turns(session)
                && adam_harness::authorization::get_pending_authorization(session.state.as_ref())
                    .is_some()
            {
                return Self::Unknown;
            }
            return Self::None;
        }
        let Ok(saved) = read(session) else {
            return Self::Unknown;
        };
        let mut cuts = Vec::new();
        for owner in owners {
            let Some(position) = saved.get(&owner).and_then(|p| p.position.as_ref()) else {
                return Self::Unknown;
            };
            if position.session_id != session.session_id {
                return Self::Unknown;
            }
            cuts.push(position.clone());
        }
        Self::Bound(cuts)
    }
    pub(crate) fn permits(&self, position: Option<&InboxPosition>) -> bool {
        match self {
            Self::None => true,
            Self::Unknown => false,
            Self::Bound(cuts) => position.is_some_and(|p| cuts.iter().any(|cut| p.after(cut))),
        }
    }
    pub(crate) fn is_held(&self) -> bool {
        !matches!(self, Self::None)
    }
}

#[cfg(test)]
#[path = "held_request_admission_tests.rs"]
mod tests;
