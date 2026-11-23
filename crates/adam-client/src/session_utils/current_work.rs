//! Source-bound current native work. Only typed server events create or settle live work.
use super::{AuthorizationIdentity, TurnStatus};
use adam_protocol::{InputRequestKind, StreamEventBody};
use std::collections::BTreeSet;

/// What the owning native turn is currently waiting on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitingOn {
    Session,
    Interaction,
    Work,
}

/// An unresolved owner call, without copying its potentially private input into a second view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeCallWork {
    pub call_id: String,
    pub sequence: u64,
    pub step_index: u64,
    pub turn_id: String,
}

/// Current native work, independent of response/session transport boundaries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CurrentWork {
    pub turn_id: Option<String>,
    pub runtime_calls: Vec<RuntimeCallWork>,
    pub waiting: Option<WaitingOn>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InputPauseKind {
    Requested,
    Resolved,
    ApprovalSettled,
}
#[derive(Clone, PartialEq, Eq)]
struct InputPause {
    kind: InputPauseKind,
    sequence: u64,
    step_index: u64,
    turn_id: String,
    requests: Vec<(InputRequestKind, String)>,
}
impl InputPause {
    fn from_event(event: &StreamEventBody) -> Option<Self> {
        let (kind, sequence, step_index, turn_id, requests) = match event {
            StreamEventBody::InputRequested(data) => (
                InputPauseKind::Requested,
                data.sequence,
                data.step_index,
                &data.turn_id,
                data.requests
                    .iter()
                    .map(|request| (request.kind, request.request_id.clone()))
                    .collect::<Vec<_>>(),
            ),
            StreamEventBody::InputResolved(data) => (
                InputPauseKind::Resolved,
                data.sequence,
                data.step_index,
                &data.turn_id,
                data.resolutions
                    .iter()
                    .map(|request| (request.kind, request.request_id.clone()))
                    .collect(),
            ),
            StreamEventBody::ApprovalSettled(data) => (
                InputPauseKind::ApprovalSettled,
                data.sequence,
                data.step_index,
                &data.turn_id,
                vec![(InputRequestKind::ToolApproval, data.request_id.clone())],
            ),
            _ => return None,
        };
        (!requests.is_empty()).then(|| Self {
            kind,
            sequence,
            step_index,
            turn_id: turn_id.clone(),
            requests,
        })
    }
}

#[derive(Clone)]
struct PendingInput {
    id: String,
    kind: InputRequestKind,
    sequence: u64,
    step_index: u64,
}
#[derive(Clone, Default)]
pub(crate) struct WorkProjection {
    owner: Option<(String, u64)>,
    last_owner: Option<(String, u64)>,
    session_ended: bool,
    calls: Vec<RuntimeCallWork>,
    closed: BTreeSet<(u64, String)>,
    completed_steps: BTreeSet<u64>,
    latest_step: u64,
    model_step: Option<u64>,
    inputs: Vec<PendingInput>,
    input_pause: Option<InputPause>,
    authorizations: Vec<AuthorizationIdentity>,
    observed: bool,
    terminal_status: Option<TurnStatus>,
}
impl WorkProjection {
    fn owns(&self, turn: &str, sequence: u64) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|(id, seq)| id == turn && *seq == sequence)
    }
    fn start(&mut self, turn: &str, sequence: u64) {
        if self.owns(turn, sequence)
            || self.session_ended
            || self
                .last_owner
                .as_ref()
                .is_some_and(|(_, last)| sequence <= *last)
        {
            return;
        }
        *self = Self {
            owner: Some((turn.into(), sequence)),
            last_owner: Some((turn.into(), sequence)),
            observed: true,
            ..Self::default()
        };
    }
    fn finish(&mut self, status: TurnStatus) {
        *self = Self {
            observed: true,
            terminal_status: Some(status),
            last_owner: self.last_owner.clone(),
            session_ended: self.session_ended,
            ..Self::default()
        };
    }
    fn request(&mut self, id: &str, sequence: u64, step: u64, turn: &str) {
        if !self.owns(turn, sequence)
            || step < self.latest_step
            || self.closed.contains(&(step, id.into()))
        {
            return;
        }
        if !self
            .calls
            .iter()
            .any(|call| call.call_id == id && call.sequence == sequence && call.step_index == step)
        {
            self.calls.push(RuntimeCallWork {
                call_id: id.into(),
                sequence,
                step_index: step,
                turn_id: turn.into(),
            });
        }
    }
    pub(crate) fn observe(&mut self, event: &StreamEventBody) {
        if self.session_ended {
            return;
        }
        match event {
            StreamEventBody::TurnStarted(data) => self.start(&data.turn_id, data.sequence),
            StreamEventBody::StepStarted(data) => {
                // A bounded native response may start at its explicit step source. An ended
                // turn is never resurrected by a late step or result without a new start.
                if !self.observed {
                    self.start(&data.turn_id, data.sequence);
                }
                if !self.owns(&data.turn_id, data.sequence)
                    || data.step_index < self.latest_step
                    || self.completed_steps.contains(&data.step_index)
                {
                    return;
                }
                self.latest_step = data.step_index;
                self.model_step = Some(data.step_index);
                self.closed.retain(|(step, _)| *step >= self.latest_step);
                self.completed_steps
                    .retain(|step| *step >= self.latest_step);
            }
            StreamEventBody::StepCompleted(data) => {
                if !self.owns(&data.turn_id, data.sequence) || data.step_index < self.latest_step {
                    return;
                }
                self.completed_steps.insert(data.step_index);
                if self.model_step == Some(data.step_index) {
                    self.model_step = None;
                }
            }
            StreamEventBody::ActionsRequested(data) => {
                for action in &data.actions {
                    if action.parent_call_id().is_none() {
                        self.request(
                            action.call_id(),
                            data.sequence,
                            data.step_index,
                            &data.turn_id,
                        );
                    }
                }
            }
            StreamEventBody::InputRequested(data) => {
                if !self.owns(&data.turn_id, data.sequence) {
                    return;
                }
                for request in &data.requests {
                    if request.action.parent_call_id.is_none() {
                        self.request(
                            &request.action.call_id,
                            data.sequence,
                            data.step_index,
                            &data.turn_id,
                        );
                    }
                    if let Some(existing) =
                        self.inputs.iter_mut().find(|r| r.id == request.request_id)
                    {
                        *existing = PendingInput {
                            id: request.request_id.clone(),
                            kind: request.kind,
                            sequence: data.sequence,
                            step_index: data.step_index,
                        };
                    } else {
                        self.inputs.push(PendingInput {
                            id: request.request_id.clone(),
                            kind: request.kind,
                            sequence: data.sequence,
                            step_index: data.step_index,
                        });
                    }
                }
                if let Some(pause) = InputPause::from_event(event) {
                    self.input_pause = Some(pause);
                }
            }
            StreamEventBody::InputResolved(data) => {
                if !self.owns(&data.turn_id, data.sequence) {
                    return;
                }
                let before = self.inputs.len();
                self.inputs.retain(|request| {
                    request.sequence != data.sequence
                        || request.step_index != data.step_index
                        || !data.resolutions.iter().any(|resolution| {
                            resolution.request_id == request.id && resolution.kind == request.kind
                        })
                });
                if before != self.inputs.len() {
                    self.input_pause = if self.inputs.is_empty() {
                        None
                    } else {
                        InputPause::from_event(event)
                    };
                }
            }
            StreamEventBody::ApprovalSettled(data) => {
                if !self.owns(&data.turn_id, data.sequence) {
                    return;
                }
                let before = self.inputs.len();
                self.inputs.retain(|request| {
                    request.kind != InputRequestKind::ToolApproval
                        || request.id != data.request_id
                        || request.sequence != data.sequence
                        || request.step_index != data.step_index
                });
                if before != self.inputs.len() {
                    self.input_pause = if self.inputs.is_empty() {
                        None
                    } else {
                        InputPause::from_event(event)
                    };
                }
            }
            StreamEventBody::AuthorizationRequired(data) => {
                if self.owns(&data.turn_id, data.sequence) && data.webhook_url.is_some() {
                    let identity = AuthorizationIdentity::required(data);
                    if !self.authorizations.contains(&identity) {
                        self.authorizations.push(identity);
                    }
                }
            }
            StreamEventBody::AuthorizationCompleted(data) => {
                self.authorizations.retain(|identity| {
                    !identity.matches(
                        &data.name,
                        data.attempt_id.as_deref(),
                        data.sequence,
                        &data.turn_id,
                    )
                });
            }
            StreamEventBody::ActionResult(data) => {
                if !self.owns(&data.turn_id, data.sequence)
                    || data.result.parent_call_id().is_some()
                    || data
                        .task
                        .as_ref()
                        .is_some_and(|task| !task.matches_result(data))
                {
                    return;
                }
                let before = self.calls.len();
                self.calls.retain(|call| {
                    call.call_id != data.result.call_id()
                        || call.step_index != data.step_index
                        || call.sequence != data.sequence
                });
                if before != self.calls.len() {
                    self.closed
                        .insert((data.step_index, data.result.call_id().into()));
                }
            }
            StreamEventBody::TurnCompleted(data) => {
                if self.owns(&data.turn_id, data.sequence) {
                    self.finish(TurnStatus::Completed);
                }
            }
            StreamEventBody::TurnCancelled(data) => {
                if self.owns(&data.turn_id, data.sequence) {
                    self.finish(TurnStatus::Completed);
                }
            }
            StreamEventBody::TurnFailed(data) => {
                if self.owns(&data.turn_id, data.sequence) {
                    self.finish(TurnStatus::Failed);
                }
            }
            StreamEventBody::SessionCompleted => {
                self.finish(TurnStatus::Completed);
                self.session_ended = true;
            }
            StreamEventBody::SessionFailed(_) => {
                self.finish(TurnStatus::Failed);
                self.session_ended = true;
            }
            _ => {}
        }
    }
    /// The exact admitted input event that leaves the owner waiting on human input.
    pub(crate) fn is_input_pause(&self, event: &StreamEventBody) -> bool {
        self.waiting() == Some(WaitingOn::Interaction)
            && !self.inputs.is_empty()
            && self
                .input_pause
                .as_ref()
                .is_some_and(|pause| InputPause::from_event(event).as_ref() == Some(pause))
    }
    pub(crate) fn observed(&self) -> bool {
        self.observed
    }
    pub(crate) fn status(&self) -> Option<TurnStatus> {
        self.terminal_status.or_else(|| {
            matches!(
                self.waiting(),
                Some(WaitingOn::Interaction | WaitingOn::Work)
            )
            .then_some(TurnStatus::Waiting)
        })
    }
    pub(crate) fn snapshot(&self) -> CurrentWork {
        CurrentWork {
            turn_id: self.owner.as_ref().map(|(id, _)| id.clone()),
            runtime_calls: self.calls.clone(),
            waiting: self.waiting(),
        }
    }
    pub(crate) fn waiting(&self) -> Option<WaitingOn> {
        self.owner.as_ref().map(|_| {
            if self.model_step.is_some() {
                WaitingOn::Session
            } else if !self.inputs.is_empty() || !self.authorizations.is_empty() {
                WaitingOn::Interaction
            } else if self.calls.iter().any(|call| {
                call.step_index < self.latest_step
                    || self.completed_steps.contains(&call.step_index)
            }) {
                WaitingOn::Work
            } else {
                WaitingOn::Session
            }
        })
    }
}
