//! Ordered, admitted session input (`execution/session/input-queue.ts`).
//!
//! Entries are private; callers receive typed admission and selection values. Everything here is
//! rebuilt deterministically on replay.

use indexmap::IndexSet;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use adam_harness::messages::coalesce_deliveries;
use adam_protocol::{
    DeliverHookPayload, DeliverPayload, JsonValue, SessionAuthContext, TaskDeliveryPolicy,
    TurnPolicy,
};

use super::held_request_admission::{HeldAdmission, InboxPosition};
use super::turn_principal::{
    Speakers, delivery_matches_turn_principal_with, has_another_speakers_text, is_another_speakers,
};
use crate::error::SessionResult;

#[cfg(test)]
#[path = "input_queue_held_admission_tests.rs"]
mod held_admission_tests;

/// Control inputs that do not start a model turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum SessionControl {
    Clear,
    Compact,
    Expired,
    Reset,
}

/// Task cohort index (`taskId -> cohortId`).
pub type TaskCohorts = BTreeMap<String, String>;

/// One admitted delivery.
#[derive(Clone, Debug, PartialEq)]
pub struct DeliveryAdmission {
    pub delivery: DeliverHookPayload,
    pub sequence: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum QueuedSessionInput {
    Delivery {
        delivery: DeliverHookPayload,
        sequence: u64,
    },
    Control {
        control: SessionControl,
        sequence: u64,
    },
    Authorization {
        attempt_id: String,
        payload: DeliverPayload,
        sequence: u64,
    },
}

impl QueuedSessionInput {
    fn sequence(&self) -> u64 {
        match self {
            QueuedSessionInput::Delivery { sequence, .. }
            | QueuedSessionInput::Control { sequence, .. }
            | QueuedSessionInput::Authorization { sequence, .. } => *sequence,
        }
    }
    fn as_delivery(&self) -> Option<(&DeliverHookPayload, u64)> {
        match self {
            QueuedSessionInput::Delivery { delivery, sequence } => Some((delivery, *sequence)),
            _ => None,
        }
    }
}

/// One selected turn: the (possibly coalesced) delivery plus the admissions folded into it.
#[derive(Clone, Debug, PartialEq)]
pub struct TurnSelection {
    pub delivery_origins: Vec<super::delivery_state::DeliveryOrigin>,
    #[doc(hidden)]
    pub receipt_evidence: Vec<super::delivery_receipts::DeliveryReceiptEvidence>,
    pub delivery: DeliverHookPayload,
    /// True only for a lone, callerless conversational delivery that arrived while nothing else
    /// was pending.
    pub handoff_eligible: bool,
    /// Sequences of every admission folded into this turn.
    pub sequences: Vec<u64>,
    /// An earlier build chose this other speaker's text for the turn that ran.
    pub(super) recorded_together: bool,
}

impl TurnSelection {
    pub(crate) fn into_step_payload(self) -> super::turn_step_types::TurnStepPayload {
        super::turn_step_types::TurnStepPayload {
            receipt_evidence: self.receipt_evidence,
            delivery_origins: self.delivery_origins,
            delivery: Some(self.delivery),
            recorded_together: self.recorded_together,
            ..Default::default()
        }
    }
}

/// What the queue hands the owner next.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionInputSelection {
    Turn(TurnSelection),
    Control(SessionControl),
    AuthorizationResume { payloads: Vec<DeliverPayload> },
}

/// Options for [`SessionInputQueue::take_next`].
#[derive(Clone, Debug, Default)]
pub struct TakeNextOptions {
    /// An active or human-input-held turn's owner. Outer absence means no turn is held;
    /// `Some(None)` binds an anonymous turn without borrowing authenticated authority.
    pub held_principal: Option<Option<SessionAuthContext>>,
    pub defer_deliveries: bool,
    /// The session's task-delivery policy; absent means `cohort`. Under `auto` a task result
    /// starts a turn without waiting for the rest of its cohort.
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
    /// Attempt ids of the open authorization challenge.
    pub expected_attempt_ids: BTreeSet<String>,
    /// Sequence of a delivery admitted while nothing else was pending.
    pub fresh_sequence: Option<u64>,
    /// Task ids whose parent-recorded outcome is already set on session state, independent of
    /// the queue's own `seen`/cancelled bookkeeping (`session.cancel({ tasks: true })` records
    /// terminal views directly, without enqueueing a notification). Excluded from a pending
    /// cohort even though the queue never observed them.
    pub resolved_task_ids: BTreeSet<String>,
    /// How people who share the held turn's principal are read.
    pub speakers: Speakers,
}

/// The owner's ordered input queue.
#[derive(Debug, Default)]
pub struct SessionInputQueue {
    pending_authorization_ids: BTreeSet<String>,
    native_positions: BTreeMap<u64, InboxPosition>,
    native_origins: BTreeMap<u64, Vec<super::delivery_state::DeliveryOrigin>>,
    control_origins: BTreeMap<SessionControl, Vec<super::delivery_state::DeliveryOrigin>>,
    held_admission: HeldAdmission,
    accepted_receipts: BTreeMap<u64, Vec<super::delivery_receipts::DeliveryReceiptEvidence>>,
    entries: Vec<QueuedSessionInput>,
    cancelled_task_ids: BTreeSet<String>,
    seen_task_delivery_ids: BTreeSet<String>,
    seen_delivery_ids: BTreeSet<String>,
    admitted_keys: Arc<Mutex<IndexSet<String>>>,
    next_sequence: u64,
    /// The background task the current turn executes for, when a parent task delegated it.
    caller_task_id: Option<String>,
    /// The input requests the current hold is waiting on.
    held_request_ids: BTreeSet<String>,
}

/// Native-only continuation image. It is decoded only from the verified current cursor, never
/// from a command payload. Admission evidence still undergoes its normal publication checks.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueueCheckpoint {
    pending_authorization_ids: BTreeSet<String>,
    native_positions: BTreeMap<u64, InboxPosition>,
    native_origins: BTreeMap<u64, Vec<super::delivery_state::DeliveryOrigin>>,
    control_origins: BTreeMap<SessionControl, Vec<super::delivery_state::DeliveryOrigin>>,
    held_admission: HeldAdmission,
    accepted_receipts: BTreeMap<u64, Vec<super::delivery_receipts::DeliveryReceiptEvidence>>,
    entries: Vec<QueuedSessionInput>,
    cancelled_task_ids: BTreeSet<String>,
    seen_task_delivery_ids: BTreeSet<String>,
    seen_delivery_ids: BTreeSet<String>,
    admitted_keys: IndexSet<String>,
    next_sequence: u64,
    caller_task_id: Option<String>,
    held_request_ids: BTreeSet<String>,
}

impl SessionInputQueue {
    pub(crate) fn checkpoint(&self) -> QueueCheckpoint {
        QueueCheckpoint {
            pending_authorization_ids: self.pending_authorization_ids.clone(),
            native_positions: self.native_positions.clone(),
            native_origins: self.native_origins.clone(),
            control_origins: self.control_origins.clone(),
            held_admission: self.held_admission.clone(),
            accepted_receipts: self.accepted_receipts.clone(),
            entries: self.entries.clone(),
            cancelled_task_ids: self.cancelled_task_ids.clone(),
            seen_task_delivery_ids: self.seen_task_delivery_ids.clone(),
            seen_delivery_ids: self.seen_delivery_ids.clone(),
            admitted_keys: self.admitted_keys.lock().clone(),
            next_sequence: self.next_sequence,
            caller_task_id: self.caller_task_id.clone(),
            held_request_ids: self.held_request_ids.clone(),
        }
    }

    pub(crate) fn from_checkpoint(value: QueueCheckpoint) -> Self {
        Self {
            pending_authorization_ids: value.pending_authorization_ids,
            native_positions: value.native_positions,
            native_origins: value.native_origins,
            control_origins: value.control_origins,
            held_admission: value.held_admission,
            accepted_receipts: value.accepted_receipts,
            entries: value.entries,
            cancelled_task_ids: value.cancelled_task_ids,
            seen_task_delivery_ids: value.seen_task_delivery_ids,
            seen_delivery_ids: value.seen_delivery_ids,
            admitted_keys: Arc::new(Mutex::new(value.admitted_keys)),
            next_sequence: value.next_sequence,
            caller_task_id: value.caller_task_id,
            held_request_ids: value.held_request_ids,
        }
    }
}

impl SessionInputQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn bind_delivery_origins(
        &mut self,
        sequence: u64,
        event_id: &str,
        delivery: &DeliverHookPayload,
    ) {
        self.native_origins.insert(
            sequence,
            (0..delivery.payloads.len())
                .map(|index| super::delivery_state::DeliveryOrigin {
                    event_id: event_id.into(),
                    payload_index: index,
                    selected_index: index,
                    response_indices: (0..delivery.payloads[index]
                        .input_responses
                        .as_ref()
                        .map_or(0, Vec::len))
                        .map(Some)
                        .collect(),
                })
                .collect(),
        );
    }
    pub(crate) fn rebind_original_payload_indices(&mut self, sequence: u64, ordinals: &[usize]) {
        if let Some(origins) = self.native_origins.get_mut(&sequence) {
            for origin in origins {
                if let Some(index) = ordinals.get(origin.selected_index) {
                    origin.payload_index = *index;
                }
            }
        }
    }
    fn selected_origins(
        &self,
        selected: &[(DeliverHookPayload, u64)],
    ) -> Vec<super::delivery_state::DeliveryOrigin> {
        let mut output = Vec::new();
        let mut offset = 0;
        for (delivery, sequence) in selected {
            if let Some(origins) = self.native_origins.get(sequence) {
                for origin in origins {
                    let mut origin = origin.clone();
                    origin.selected_index += offset;
                    output.push(origin);
                }
            }
            offset += delivery.payloads.len();
        }
        output
    }
    pub fn pending_count(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn bind_native_position(&mut self, sequence: u64, position: InboxPosition) {
        if self
            .entries
            .iter()
            .any(|entry| entry.sequence() == sequence)
        {
            self.native_positions.insert(sequence, position);
        }
    }
    pub(crate) fn bind_current_hold(&mut self, session: &adam_harness::types::HarnessSession) {
        self.held_admission = HeldAdmission::for_session(session);
        self.held_request_ids =
            adam_harness::input_requests::get_pending_input_request_ids(session.state.as_ref())
                .into_iter()
                .collect();
        self.pending_authorization_ids =
            adam_harness::authorization::get_pending_authorization(session.state.as_ref())
                .into_iter()
                .flat_map(|pending| pending.challenges)
                .map(|challenge| adam_harness::authorization::authorization_attempt_key(&challenge))
                .collect();
        let live = self
            .entries
            .iter()
            .map(QueuedSessionInput::sequence)
            .collect::<BTreeSet<_>>();
        self.native_positions
            .retain(|sequence, _| live.contains(sequence));
    }
    fn blocks_queued_text(&self, delivery: &DeliverHookPayload, sequence: u64) -> bool {
        delivery.turn_policy == Some(TurnPolicy::Queue)
            && delivery.task_delivery_id.is_none()
            && self.held_admission.is_held()
            && !self
                .held_admission
                .permits(self.native_positions.get(&sequence))
    }

    pub(crate) fn bind_native_receipt(
        &mut self,
        sequence: u64,
        receipt: adam_protocol::AcceptedDeliveryReceipt,
        inherited_auth: Option<&JsonValue>,
    ) {
        let pending: BTreeSet<u64> = self
            .entries
            .iter()
            .map(QueuedSessionInput::sequence)
            .collect();
        self.accepted_receipts
            .retain(|sequence, _| pending.contains(sequence));
        if pending.contains(&sequence) {
            let captured = self
                .delivery(sequence)
                .map(|delivery| {
                    super::delivery_receipts::capture_delivery_receipts(
                        delivery,
                        &receipt,
                        inherited_auth,
                    )
                })
                .unwrap_or_default();
            self.accepted_receipts.entry(sequence).or_insert(captured);
        }
    }

    fn receipt_evidence(
        &self,
        entries: &[(DeliverHookPayload, u64)],
    ) -> Vec<super::delivery_receipts::DeliveryReceiptEvidence> {
        entries
            .iter()
            .enumerate()
            .flat_map(|(index, (_, sequence))| {
                self.accepted_receipts
                    .get(sequence)
                    .map(|evidence| {
                        super::delivery_receipts::prefix_receipt_evidence(
                            evidence,
                            (entries.len() > 1).then_some(index),
                        )
                    })
                    .unwrap_or_default()
            })
            .collect()
    }

    pub(crate) fn native_receipts_for_admission(
        &self,
        sequence: u64,
    ) -> Vec<super::delivery_receipts::DeliveryReceiptEvidence> {
        self.accepted_receipts
            .get(&sequence)
            .cloned()
            .unwrap_or_default()
    }

    pub(crate) fn replace_delivery_with_indices(
        &mut self,
        sequence: u64,
        delivery: Option<DeliverHookPayload>,
        indices: Option<&[crate::child_session_runtime::RoutedPayloadIndices]>,
    ) -> SessionResult<()> {
        if let Some(origins) = self.native_origins.get(&sequence) {
            let next = super::delivery_state::route_origins(origins, indices)?;
            self.native_origins.insert(sequence, next);
        }
        self.replace_delivery(sequence, delivery);
        Ok(())
    }

    pub(crate) fn admitted_keys(&self) -> Arc<Mutex<IndexSet<String>>> {
        self.admitted_keys.clone()
    }

    /// Records first delivery keys too; duplicates never refresh their insertion order.
    pub(crate) fn remember_key(&self, key: &str) -> bool {
        let mut keys = self.admitted_keys.lock();
        if !keys.insert(key.to_string()) {
            return false;
        }
        if keys.len() > adam_protocol::session::DELIVERY_IDEMPOTENCY_WINDOW {
            keys.shift_remove_index(0);
        }
        true
    }

    /// Admits a delivery unless it repeats or belongs to a cancelled task.
    pub fn enqueue_delivery(
        &mut self,
        mut delivery: DeliverHookPayload,
    ) -> Option<DeliveryAdmission> {
        for payload in &mut delivery.payloads {
            payload.approval_response_source_id = None;
            payload.extra.remove("approvalResponseSourceId");
        }
        if let Some(key) = &delivery.idempotency_key
            && !self.remember_key(key)
        {
            return None;
        }
        if let Some(id) = &delivery.delivery_id {
            if self.seen_delivery_ids.contains(id) {
                return None;
            }
            self.seen_delivery_ids.insert(id.clone());
        }
        if let Some(delivery_id) = task_delivery_id(&delivery) {
            let deduplication_id = match terminal_task_id(&delivery) {
                Some(terminal) => format!("{terminal}:ready"),
                None => delivery_id.clone(),
            };
            if self.seen_task_delivery_ids.contains(&deduplication_id)
                || self.is_cancelled_task_delivery(&delivery_id)
            {
                return None;
            }
            self.seen_task_delivery_ids.insert(deduplication_id);
        }
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.entries.push(QueuedSessionInput::Delivery {
            delivery: delivery.clone(),
            sequence,
        });
        Some(DeliveryAdmission { delivery, sequence })
    }

    /// A caller's own task id counts as seen so its echo is not admitted twice.
    /// Binds the task the next turn executes for (or none), so a person's answer that exact
    /// parent task forwards can reach a held input request of that turn.
    pub fn set_caller_task(&mut self, task_id: Option<String>) {
        self.caller_task_id = task_id;
    }

    pub fn remember_task(&mut self, task_id: &str) {
        self.seen_task_delivery_ids.insert(task_id.to_string());
    }

    pub fn is_task_cancelled(&self, task_id: &str) -> bool {
        self.cancelled_task_ids.contains(task_id)
    }

    pub(crate) fn has_queued_reset(&self) -> bool {
        self.entries.iter().any(|entry| {
            matches!(
                entry,
                QueuedSessionInput::Control {
                    control: SessionControl::Reset,
                    ..
                }
            )
        })
    }

    pub(crate) fn bind_control_origin(&mut self, control: SessionControl, event_id: &str) {
        self.control_origins.entry(control).or_default().push(
            super::delivery_state::DeliveryOrigin {
                event_id: event_id.into(),
                payload_index: 0,
                selected_index: 0,
                response_indices: Vec::new(),
            },
        );
    }
    pub(crate) fn take_control_origins(
        &mut self,
        control: SessionControl,
    ) -> Vec<super::delivery_state::DeliveryOrigin> {
        self.control_origins.remove(&control).unwrap_or_default()
    }
    pub fn enqueue_control(&mut self, control: SessionControl) {
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        self.entries
            .push(QueuedSessionInput::Control { control, sequence });
    }

    /// Keeps one payload per authorization attempt; a repeated callback is dropped.
    pub fn enqueue_authorization(&mut self, payloads: &[DeliverPayload]) {
        for payload in payloads {
            let Some(attempt_id) = authorization_attempt_id(payload) else {
                continue;
            };
            if self.entries.iter().any(|entry| {
                matches!(entry, QueuedSessionInput::Authorization { attempt_id: existing, .. } if *existing == attempt_id)
            }) {
                continue;
            }
            let sequence = self.next_sequence;
            self.next_sequence += 1;
            self.entries.push(QueuedSessionInput::Authorization {
                attempt_id,
                payload: payload.clone(),
                sequence,
            });
        }
    }

    pub fn delivery(&self, sequence: u64) -> Option<&DeliverHookPayload> {
        self.entries.iter().find_map(|entry| match entry {
            QueuedSessionInput::Delivery {
                delivery,
                sequence: candidate,
            } if *candidate == sequence => Some(delivery),
            _ => None,
        })
    }

    /// Task lifecycle effects must be applied even while their cohort report is held.
    pub fn task_deliveries(&self) -> Vec<DeliveryAdmission> {
        self.entries
            .iter()
            .filter_map(|entry| {
                let (delivery, sequence) = entry.as_delivery()?;
                delivery
                    .payloads
                    .iter()
                    .any(|payload| payload.task.is_some())
                    .then(|| DeliveryAdmission {
                        delivery: delivery.clone(),
                        sequence,
                    })
            })
            .collect()
    }

    pub fn replace_delivery(&mut self, sequence: u64, delivery: Option<DeliverHookPayload>) {
        let Some(index) = self
            .entries
            .iter()
            .position(|entry| matches!(entry.as_delivery(), Some((_, s)) if s == sequence))
        else {
            return;
        };
        match delivery {
            None => {
                self.entries.remove(index);
            }
            Some(delivery) => {
                self.entries[index] = QueuedSessionInput::Delivery { delivery, sequence };
            }
        }
    }

    /// Drops queued notifications from a cancelled task and refuses later ones.
    pub fn cancel_task(&mut self, task_id: &str) {
        self.cancelled_task_ids.insert(task_id.to_string());
        let prefix = format!("{task_id}:");
        self.entries.retain(|entry| match entry.as_delivery() {
            None => true,
            Some((delivery, _)) => match task_delivery_id(delivery) {
                None => true,
                Some(id) => id != task_id && !id.starts_with(&prefix),
            },
        });
    }

    /// Rebuild suppression from durable task-entry state after clear or process restart.
    pub fn discard_cleared_task_notifications(
        &mut self,
        state: Option<&adam_protocol::JsonObject>,
    ) -> SessionResult<()> {
        let tasks = adam_tasks::workflow_tool_runs::get_background_workflow_tool_runs(state)
            .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
        for entry in tasks {
            if adam_tasks::workflow_tool_runs::task_results_discarded(&entry.task)
                .map_err(|error| crate::error::SessionError::message(error.to_string()))?
            {
                self.cancel_task(&entry.task.task_id);
            }
        }
        Ok(())
    }

    /// After cancellation records outcomes directly on session state, a queued notification for
    /// one of those tasks is stale: the parent already recorded and will report the outcome
    /// through its own path, so delivering the queued notification too would tell the model
    /// twice (`discardStaleNotifications`).
    pub fn discard_stale_notifications(&mut self, state: Option<&adam_protocol::JsonObject>) {
        self.entries.retain(|entry| match entry.as_delivery() {
            None => true,
            Some((delivery, _)) => !is_stale_notification(delivery, state),
        });
    }

    /// Inspect the child-routed remainder without consuming its input for the next model step.
    pub(crate) fn has_steering_message(
        &self,
        admitted: &BTreeSet<u64>,
        caller_call_id: Option<&str>,
        owner: Option<&SessionAuthContext>,
        speakers: Speakers,
    ) -> bool {
        self.entries.iter().any(|entry| {
            let Some((delivery, sequence)) = entry.as_delivery() else {
                return false;
            };
            admitted.contains(&sequence)
                && is_steering_delivery(delivery, caller_call_id)
                && delivery_matches_turn_principal_with(owner, delivery, speakers)
                && !self.blocks_queued_text(delivery, sequence)
                && delivery.payloads.iter().any(|payload| {
                    payload.message.is_some()
                        && payload.task.is_none()
                        && payload.input_responses.as_ref().is_none_or(Vec::is_empty)
                })
        })
    }

    /// Whether deliveries wait among `admitted` and none of them carries a structured answer.
    pub(crate) fn has_only_text(&self, admitted: &BTreeSet<u64>) -> bool {
        let mut waiting = self
            .entries
            .iter()
            .filter_map(QueuedSessionInput::as_delivery)
            .filter(|(_, sequence)| admitted.contains(sequence))
            .peekable();
        waiting.peek().is_some()
            && waiting.all(|(delivery, _)| {
                delivery.payloads.iter().all(|payload| {
                    payload
                        .input_responses
                        .as_ref()
                        .is_none_or(|responses| responses.is_empty())
                })
            })
    }

    /// Takes owner steering or a separately attributed structured answer. Foreign text stays
    /// queued for its own turn, including text accompanying a structured answer.
    pub fn take_steering(
        &mut self,
        admitted: &BTreeSet<u64>,
        caller_call_id: Option<&str>,
        owner: Option<&SessionAuthContext>,
    ) -> SessionResult<Option<TurnSelection>> {
        self.take_steering_with(admitted, caller_call_id, owner, Speakers::Apart)
    }

    /// Whether [`Self::take_steering_with`] depends on how speakers are read.
    pub(super) fn steering_depends_on_speakers(
        &self,
        admitted: &BTreeSet<u64>,
        caller_call_id: Option<&str>,
        owner: Option<&SessionAuthContext>,
    ) -> bool {
        self.entries.iter().any(|entry| {
            entry.as_delivery().is_some_and(|(delivery, sequence)| {
                admitted.contains(&sequence)
                    && is_another_speakers(owner, delivery)
                    && self.can_steer(delivery, sequence, caller_call_id)
            })
        })
    }

    fn has_answers(&self, delivery: &DeliverHookPayload) -> bool {
        delivery.payloads.iter().any(|payload| {
            payload
                .input_responses
                .as_ref()
                .is_some_and(|responses| !responses.is_empty())
                || authorization_attempt_id(payload)
                    .is_some_and(|id| self.pending_authorization_ids.contains(&id))
        })
    }

    /// Whether an admitted delivery may join the running turn, apart from who sent it.
    fn can_steer(
        &self,
        delivery: &DeliverHookPayload,
        sequence: u64,
        caller_call_id: Option<&str>,
    ) -> bool {
        let held_later = self.held_admission.is_held()
            && self
                .held_admission
                .permits(self.native_positions.get(&sequence));
        // A person's answer forwarded by this turn's own parent task can answer its hold,
        // subject to the same principal and request admission as a direct answer.
        let forwarded_answer = self.held_admission.is_held()
            && is_caller_task_answer(
                delivery,
                self.caller_task_id.as_deref(),
                &self.held_request_ids,
            );
        forwarded_answer
            || is_steering_delivery_with_hold(
                delivery,
                caller_call_id,
                held_later || (self.held_admission.is_held() && self.has_answers(delivery)),
            )
    }

    pub(super) fn take_steering_with(
        &mut self,
        admitted: &BTreeSet<u64>,
        caller_call_id: Option<&str>,
        owner: Option<&SessionAuthContext>,
        speakers: Speakers,
    ) -> SessionResult<Option<TurnSelection>> {
        let mut selected = Vec::new();
        let mut selected_origins = Vec::new();
        let mut selected_foreign = false;
        let mut keep = Vec::new();
        for entry in &self.entries {
            let Some((delivery, sequence)) = entry.as_delivery() else {
                keep.push(entry.clone());
                continue;
            };
            let same_principal = delivery_matches_turn_principal_with(owner, delivery, speakers);
            if !admitted.contains(&sequence)
                || !self.can_steer(delivery, sequence, caller_call_id)
                || (!same_principal && !self.has_answers(delivery))
                || (!selected.is_empty() && (selected_foreign || !same_principal))
                || selected
                    .first()
                    .is_some_and(|(prior, _): &(DeliverHookPayload, u64)| {
                        prior.workflow_responder != delivery.workflow_responder
                    })
            {
                keep.push(entry.clone());
                continue;
            }
            if same_principal && !self.blocks_queued_text(delivery, sequence) {
                let offset = selected
                    .iter()
                    .map(|(delivery, _): &(DeliverHookPayload, u64)| delivery.payloads.len())
                    .sum::<usize>();
                selected_origins.extend(
                    self.native_origins
                        .get(&sequence)
                        .into_iter()
                        .flatten()
                        .cloned()
                        .map(|mut origin| {
                            origin.selected_index += offset;
                            origin
                        }),
                );
                selected.push((delivery.clone(), sequence));
                continue;
            }
            selected_foreign = true;
            let (answer, later, answer_indices, later_indices) = split_foreign_answers(delivery);
            let origins = self
                .native_origins
                .get(&sequence)
                .cloned()
                .unwrap_or_default();
            let offset = selected
                .iter()
                .map(|(delivery, _)| delivery.payloads.len())
                .sum::<usize>();
            selected_origins.extend(project_origins(&origins, &answer_indices).into_iter().map(
                |mut origin| {
                    origin.selected_index += offset;
                    origin
                },
            ));
            self.native_origins
                .insert(sequence, project_origins(&origins, &later_indices));
            if let Some(later) = later {
                keep.push(QueuedSessionInput::Delivery {
                    delivery: later,
                    sequence,
                });
            }
            selected.push((answer, sequence));
        }
        if selected.is_empty() {
            return Ok(None);
        }
        let selection = TurnSelection {
            recorded_together: selected
                .iter()
                .any(|(delivery, _)| has_another_speakers_text(owner, delivery)),
            delivery_origins: selected_origins,
            receipt_evidence: self.receipt_evidence(&selected),
            delivery: combine(
                &selected
                    .iter()
                    .map(|(delivery, _)| delivery.clone())
                    .collect::<Vec<_>>(),
            )?,
            handoff_eligible: false,
            sequences: selected.iter().map(|(_, sequence)| *sequence).collect(),
        };
        self.entries = keep;
        Ok(Some(selection))
    }

    /// Selects the next actionable input, honoring cohort batching and the open authorization
    /// challenge.
    pub fn take_next(
        &mut self,
        cohorts: &TaskCohorts,
        options: &TakeNextOptions,
    ) -> SessionResult<Option<SessionInputSelection>> {
        self.take_next_eligible(cohorts, options, None)
    }

    /// Explicit waiting releases one verified terminal delivery without waiting for its cohort.
    /// Other speakers and controls remain in the ordinary owner queue.
    pub(super) fn take_task_wait_delivery(
        &mut self,
        eligible: &BTreeSet<u64>,
    ) -> SessionResult<Option<TurnSelection>> {
        let Some(index) = self.entries.iter().position(|entry| {
            entry
                .as_delivery()
                .is_some_and(|(_, sequence)| eligible.contains(&sequence))
        }) else {
            return Ok(None);
        };
        match self.take_selection_at(index, &TaskCohorts::new(), None, Some(eligible))? {
            SessionInputSelection::Turn(selection) => Ok(Some(selection)),
            _ => Err(crate::error::SessionError::message(
                "The task wait selected a non-delivery input.",
            )),
        }
    }

    pub(super) fn take_next_for_held_caller(
        &mut self,
        cohorts: &TaskCohorts,
        options: &TakeNextOptions,
        held: Option<&super::held_caller::HeldCaller>,
        owned_deliveries: &BTreeSet<String>,
    ) -> SessionResult<Option<SessionInputSelection>> {
        let eligible = self.eligible_for_held_caller(held, owned_deliveries);
        self.take_next_eligible(cohorts, options, eligible.as_ref())
    }

    /// Whether [`Self::take_next_for_held_caller`] depends on how speakers are read.
    pub(super) fn next_depends_on_speakers(
        &self,
        cohorts: &TaskCohorts,
        options: &TakeNextOptions,
        held: Option<&super::held_caller::HeldCaller>,
        owned_deliveries: &BTreeSet<String>,
    ) -> bool {
        let Some(owner) = &options.held_principal else {
            return false;
        };
        let eligible = self.eligible_for_held_caller(held, owned_deliveries);
        self.next_actionable_index(cohorts, options, Speakers::Together, eligible.as_ref())
            .and_then(|index| self.entries[index].as_delivery())
            .is_some_and(|(delivery, _)| is_another_speakers(owner.as_ref(), delivery))
    }

    fn eligible_for_held_caller(
        &self,
        held: Option<&super::held_caller::HeldCaller>,
        owned_deliveries: &BTreeSet<String>,
    ) -> Option<BTreeSet<u64>> {
        held.map(|held| {
            self.entries
                .iter()
                .filter_map(|entry| {
                    entry.as_delivery().and_then(|(delivery, sequence)| {
                        held.accepts(delivery, owned_deliveries).then_some(sequence)
                    })
                })
                .collect()
        })
    }

    pub(super) fn has_activity_for_held_caller(
        &self,
        held: &super::held_caller::HeldCaller,
        owned_deliveries: &BTreeSet<String>,
    ) -> bool {
        self.entries.iter().any(|entry| match entry {
            QueuedSessionInput::Delivery { delivery, .. } => {
                held.accepts(delivery, owned_deliveries)
            }
            _ => true,
        })
    }

    pub(super) fn take_bound_authorizations(&mut self) -> Option<Vec<DeliverPayload>> {
        self.take_authorizations(&self.pending_authorization_ids.clone())
    }

    fn take_authorizations(&mut self, expected: &BTreeSet<String>) -> Option<Vec<DeliverPayload>> {
        self.entries.retain(|entry| match entry {
            QueuedSessionInput::Authorization { attempt_id, .. } => expected.contains(attempt_id),
            _ => true,
        });
        if !expected.is_empty() {
            let collected: BTreeMap<&str, &DeliverPayload> = self
                .entries
                .iter()
                .filter_map(|entry| match entry {
                    QueuedSessionInput::Authorization {
                        attempt_id,
                        payload,
                        ..
                    } => Some((attempt_id.as_str(), payload)),
                    _ => None,
                })
                .collect();
            if expected
                .iter()
                .all(|attempt_id| collected.contains_key(attempt_id.as_str()))
            {
                let payloads: Vec<DeliverPayload> = expected
                    .iter()
                    .map(|attempt_id| collected[attempt_id.as_str()].clone())
                    .collect();
                self.entries
                    .retain(|entry| !matches!(entry, QueuedSessionInput::Authorization { .. }));
                return Some(payloads);
            }
        }
        None
    }

    fn take_next_eligible(
        &mut self,
        cohorts: &TaskCohorts,
        options: &TakeNextOptions,
        eligible: Option<&BTreeSet<u64>>,
    ) -> SessionResult<Option<SessionInputSelection>> {
        if let Some(payloads) = self.take_authorizations(&options.expected_attempt_ids) {
            return Ok(Some(SessionInputSelection::AuthorizationResume {
                payloads,
            }));
        }
        let Some(index) = self.next_actionable_index(cohorts, options, options.speakers, eligible)
        else {
            return Ok(None);
        };
        if let Some((delivery, sequence)) = self.entries[index].as_delivery()
            && (self.blocks_queued_text(delivery, sequence)
                || options.held_principal.as_ref().is_some_and(|owner| {
                    !delivery_matches_turn_principal_with(
                        owner.as_ref(),
                        delivery,
                        options.speakers,
                    )
                }))
        {
            let (answer, later, answer_indices, later_indices) = split_foreign_answers(delivery);
            let origins = self
                .native_origins
                .get(&sequence)
                .cloned()
                .unwrap_or_default();
            let answer_origins = project_origins(&origins, &answer_indices);
            self.native_origins
                .insert(sequence, project_origins(&origins, &later_indices));
            self.replace_delivery(sequence, later);
            return Ok(Some(SessionInputSelection::Turn(TurnSelection {
                recorded_together: false,
                delivery_origins: answer_origins,
                receipt_evidence: self.receipt_evidence(&[(answer.clone(), sequence)]),
                delivery: answer,
                handoff_eligible: false,
                sequences: vec![sequence],
            })));
        }
        let selection = self.take_selection_at(index, cohorts, options.fresh_sequence, eligible)?;
        Ok(Some(match (selection, &options.held_principal) {
            (SessionInputSelection::Turn(selection), Some(owner)) => {
                SessionInputSelection::Turn(TurnSelection {
                    recorded_together: has_another_speakers_text(
                        owner.as_ref(),
                        &selection.delivery,
                    ),
                    ..selection
                })
            }
            (selection, _) => selection,
        }))
    }

    fn next_actionable_index(
        &self,
        cohorts: &TaskCohorts,
        options: &TakeNextOptions,
        speakers: Speakers,
        eligible: Option<&BTreeSet<u64>>,
    ) -> Option<usize> {
        let expected_attempt_ids = &options.expected_attempt_ids;
        let task_delivery_policy = options
            .task_delivery_policy
            .unwrap_or(TaskDeliveryPolicy::Cohort);
        let mut pending_cohorts: BTreeSet<&str> = BTreeSet::new();
        for (task_id, cohort_id) in cohorts {
            // A control step can record cancellation before its notification is admitted; wait
            // for that notification too, so it cannot trigger a second cohort report. A task
            // whose outcome is already recorded on session state (e.g. a `cancel({ tasks: true
            // })` sweep, which never enqueues a notification) is resolved regardless.
            if !self
                .seen_task_delivery_ids
                .contains(&format!("{task_id}:ready"))
                && !self.cancelled_task_ids.contains(task_id)
                && !options.resolved_task_ids.contains(task_id)
            {
                pending_cohorts.insert(cohort_id.as_str());
            }
        }
        self.entries.iter().position(|entry| match entry {
            QueuedSessionInput::Control { .. } => true,
            QueuedSessionInput::Authorization { .. } => false,
            QueuedSessionInput::Delivery { delivery, sequence } => {
                if eligible.is_some_and(|eligible| !eligible.contains(sequence)) {
                    return false;
                }
                if options.defer_deliveries {
                    return false;
                }
                if self.blocks_queued_text(delivery, *sequence)
                    && !delivery.payloads.iter().any(|payload| {
                        payload
                            .input_responses
                            .as_ref()
                            .is_some_and(|responses| !responses.is_empty())
                            || authorization_attempt_id(payload)
                                .is_some_and(|attempt| expected_attempt_ids.contains(&attempt))
                    })
                {
                    return false;
                }
                if let Some(owner) = &options.held_principal
                    && !delivery_matches_turn_principal_with(owner.as_ref(), delivery, speakers)
                    && !delivery.payloads.iter().any(|payload| {
                        payload
                            .input_responses
                            .as_ref()
                            .is_some_and(|responses| !responses.is_empty())
                            || authorization_attempt_id(payload)
                                .is_some_and(|attempt| expected_attempt_ids.contains(&attempt))
                    })
                {
                    return false;
                }
                task_delivery_policy == TaskDeliveryPolicy::Auto
                    || match terminal_cohort(delivery, cohorts) {
                        None => true,
                        Some(cohort) => !pending_cohorts.contains(cohort.as_str()),
                    }
            }
        })
    }

    fn take_selection_at(
        &mut self,
        index: usize,
        cohorts: &TaskCohorts,
        fresh_sequence: Option<u64>,
        eligible: Option<&BTreeSet<u64>>,
    ) -> SessionResult<SessionInputSelection> {
        match &self.entries[index] {
            QueuedSessionInput::Control { control, .. } => {
                let control = *control;
                self.entries.remove(index);
                return Ok(SessionInputSelection::Control(control));
            }
            QueuedSessionInput::Authorization { payload, .. } => {
                let payload = payload.clone();
                self.entries.remove(index);
                return Ok(SessionInputSelection::AuthorizationResume {
                    payloads: vec![payload],
                });
            }
            QueuedSessionInput::Delivery { delivery, .. } => {
                // A ready cohort report must not jump ahead of unrelated input queued between
                // its members.
                if let Some(ready_cohort) = terminal_cohort(delivery, cohorts) {
                    let last_sibling = self.entries.iter().rposition(|entry| {
                        entry.as_delivery().is_some_and(|(candidate, _)| {
                            terminal_cohort(candidate, cohorts).as_deref()
                                == Some(ready_cohort.as_str())
                        })
                    });
                    if let Some(last_sibling) = last_sibling {
                        let boundary = self.entries.iter().position(|entry| {
                            let position = entry.sequence();
                            let _ = position;
                            false
                        });
                        let _ = boundary;
                        let boundary = (index + 1..last_sibling).find(|position| {
                            match self.entries[*position].as_delivery() {
                                None => true,
                                Some((candidate, sequence)) => {
                                    eligible.is_none_or(|eligible| eligible.contains(&sequence))
                                        && terminal_cohort(candidate, cohorts).is_none()
                                }
                            }
                        });
                        if let Some(boundary) = boundary {
                            return self.take_selection_at(
                                boundary,
                                cohorts,
                                fresh_sequence,
                                eligible,
                            );
                        }
                    }
                }
            }
        }

        let QueuedSessionInput::Delivery {
            delivery: first,
            sequence: first_sequence,
        } = self.entries.remove(index)
        else {
            return Err(crate::error::SessionError::message(
                "Selected a non-delivery entry as a turn.",
            ));
        };
        let mut turn_entries = vec![(first.clone(), first_sequence)];
        match terminal_cohort(&first, cohorts) {
            Some(cohort) => {
                let mut siblings = Vec::new();
                self.entries.retain(|entry| match entry.as_delivery() {
                    Some((delivery, sequence))
                        if terminal_cohort(delivery, cohorts).as_deref()
                            == Some(cohort.as_str())
                            && eligible.is_none_or(|eligible| eligible.contains(&sequence)) =>
                    {
                        siblings.push((delivery.clone(), sequence));
                        false
                    }
                    _ => true,
                });
                turn_entries.extend(siblings);
            }
            None => {
                let authenticated = first
                    .auth
                    .as_ref()
                    .and_then(|auth| auth.as_ref())
                    .is_some_and(|auth| auth.principal_type != "anonymous");
                let mut caller = first.caller.clone();
                while self.entries.len() > index {
                    let Some((next, next_sequence)) = self.entries[index].as_delivery() else {
                        break;
                    };
                    if first.delivery_id.is_some()
                        || eligible.is_some_and(|eligible| !eligible.contains(&next_sequence))
                        || next.delivery_id.is_some()
                        || first.task_delivery_id.is_some()
                        || next.task_delivery_id.is_some()
                        || !authenticated
                        || first.auth != next.auth
                        || first.workflow_responder != next.workflow_responder
                        || (caller.is_some() && next.caller.is_some())
                        || self.blocks_queued_text(next, next_sequence)
                    {
                        break;
                    }
                    let next = next.clone();
                    self.entries.remove(index);
                    if caller.is_none() {
                        caller = next.caller.clone();
                    }
                    turn_entries.push((next, next_sequence));
                }
            }
        }

        let sequences: Vec<u64> = turn_entries.iter().map(|(_, sequence)| *sequence).collect();
        let combined = combine(
            &turn_entries
                .iter()
                .map(|(delivery, _)| delivery.clone())
                .collect::<Vec<_>>(),
        )?;
        Ok(SessionInputSelection::Turn(TurnSelection {
            recorded_together: false,
            delivery_origins: self.selected_origins(&turn_entries),
            receipt_evidence: self.receipt_evidence(&turn_entries),
            handoff_eligible: sequences.len() == 1
                && Some(sequences[0]) == fresh_sequence
                && combined.caller.is_none()
                && task_delivery_id(&combined).is_none()
                && self.entries.is_empty(),
            delivery: combined,
            sequences,
        }))
    }

    fn is_cancelled_task_delivery(&self, delivery_id: &str) -> bool {
        self.cancelled_task_ids.iter().any(|task_id| {
            delivery_id == task_id || delivery_id.starts_with(&format!("{task_id}:"))
        })
    }
}

/// Whether a delivery may interrupt the generation in flight.
pub fn is_steering_delivery(delivery: &DeliverHookPayload, caller_call_id: Option<&str>) -> bool {
    is_steering_delivery_with_hold(delivery, caller_call_id, false)
}
/// A person's answer that the task this turn executes forwarded to it: exactly that task's
/// `<task id>:answer:<digest>` delivery, carrying only responses to requests the turn holds now.
fn is_caller_task_answer(
    delivery: &DeliverHookPayload,
    caller_task_id: Option<&str>,
    held_request_ids: &BTreeSet<String>,
) -> bool {
    let (Some(id), Some(task)) = (delivery.task_delivery_id.as_deref(), caller_task_id) else {
        return false;
    };
    delivery.caller.is_none()
        && delivery.task_delivery_ids.is_none()
        && id
            .strip_prefix(task)
            .and_then(|rest| rest.strip_prefix(":answer:"))
            .is_some_and(|digest| !digest.is_empty() && !digest.contains(':'))
        && !delivery.payloads.is_empty()
        && delivery.payloads.iter().all(|payload| {
            payload.input_responses.as_ref().is_some_and(|responses| {
                !responses.is_empty()
                    && responses
                        .iter()
                        .all(|response| held_request_ids.contains(&response.request_id))
            }) && payload.message.is_none()
                && payload.task.is_none()
                && payload.history.is_none()
        })
}

fn is_steering_delivery_with_hold(
    delivery: &DeliverHookPayload,
    caller_call_id: Option<&str>,
    held_later: bool,
) -> bool {
    delivery.task_delivery_id.is_none()
        && (held_later || delivery.turn_policy.unwrap_or(TurnPolicy::Steer) == TurnPolicy::Steer)
        && match &delivery.caller {
            None => true,
            Some(caller) => Some(caller.call_id.as_str()) == caller_call_id,
        }
}

fn split_foreign_answers(
    delivery: &DeliverHookPayload,
) -> (
    DeliverHookPayload,
    Option<DeliverHookPayload>,
    Vec<usize>,
    Vec<usize>,
) {
    let answer_payloads: Vec<_> = delivery
        .payloads
        .iter()
        .enumerate()
        .filter_map(|(index, payload)| {
            let has_answers = payload
                .input_responses
                .as_ref()
                .is_some_and(|responses| !responses.is_empty());
            let callback = payload.extra.get("authorizationCallback");
            if !has_answers && callback.is_none() {
                return None;
            }
            Some((
                index,
                DeliverPayload {
                    approval_response_source_id: payload.approval_response_source_id.clone(),
                    input_responses: payload.input_responses.clone(),
                    state: payload.state.clone(),
                    extra: callback
                        .map(|callback| {
                            adam_protocol::JsonObject::from_iter([(
                                "authorizationCallback".into(),
                                callback.clone(),
                            )])
                        })
                        .unwrap_or_default(),
                    ..Default::default()
                },
            ))
        })
        .collect();
    let answer_indices = answer_payloads.iter().map(|(index, _)| *index).collect();
    let answer = crate::deliver_payloads::select_deliver_payloads(delivery, &answer_payloads);
    let later_payloads: Vec<_> = delivery
        .payloads
        .iter()
        .enumerate()
        .filter_map(|(index, payload)| {
            let mut next = DeliverPayload {
                input_responses: None,
                ..payload.clone()
            };
            next.extra.remove("authorizationCallback");
            (next.message.is_some()
                || next.context.is_some()
                || next.output_schema.is_some()
                || next.task.is_some()
                || !next.extra.is_empty())
            .then_some((index, next))
        })
        .collect();
    let later_indices = later_payloads.iter().map(|(index, _)| *index).collect();
    let later = crate::deliver_payloads::select_deliver_payloads(delivery, &later_payloads);
    (
        answer,
        (!later.payloads.is_empty()).then_some(later),
        answer_indices,
        later_indices,
    )
}

fn combine(entries: &[DeliverHookPayload]) -> SessionResult<DeliverHookPayload> {
    if entries.len() == 1 {
        return Ok(entries[0].clone());
    }
    let task_delivery_ids: Vec<String> = entries
        .iter()
        .flat_map(|entry| {
            entry
                .task_delivery_ids
                .clone()
                .unwrap_or_else(|| entry.task_delivery_id.clone().into_iter().collect())
        })
        .collect();
    Ok(DeliverHookPayload {
        task_delivery_ids: (!task_delivery_ids.is_empty()).then_some(task_delivery_ids),
        ..coalesce_deliveries(entries)?
    })
}

fn authorization_attempt_id(payload: &DeliverPayload) -> Option<String> {
    payload
        .extra
        .get("authorizationCallback")?
        .get("attemptId")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

fn task_delivery_id(delivery: &DeliverHookPayload) -> Option<String> {
    delivery.task_delivery_id.clone().or_else(|| {
        delivery
            .caller
            .as_ref()
            .and_then(|caller| caller.task_id.clone())
    })
}

/// Task delivery ids are `<taskId>` or `<taskId>:<event>`; derived task ids never contain `:`.
fn task_id_of_delivery(delivery_id: &str) -> &str {
    delivery_id
        .split_once(':')
        .map_or(delivery_id, |(id, _)| id)
}

fn is_notification_only(delivery: &DeliverHookPayload) -> bool {
    delivery
        .payloads
        .iter()
        .all(|payload| payload.task.is_none())
}

/// The parent already recorded this task's outcome, so the delivery cannot notify the model
/// again (`hasRecordedTaskOutcome`).
fn has_recorded_task_outcome(
    delivery: &DeliverHookPayload,
    state: Option<&adam_protocol::JsonObject>,
) -> bool {
    let Some(delivery_id) = &delivery.task_delivery_id else {
        return false;
    };
    let task_id = task_id_of_delivery(delivery_id);
    adam_tasks::workflow_tool_runs::find_background_workflow_tool_run(state, task_id)
        .ok()
        .flatten()
        .is_some_and(|entry| entry.task.outcome.is_some())
}

fn is_stale_notification(
    delivery: &DeliverHookPayload,
    state: Option<&adam_protocol::JsonObject>,
) -> bool {
    is_notification_only(delivery) && has_recorded_task_outcome(delivery, state)
}

fn terminal_cohort(delivery: &DeliverHookPayload, cohorts: &TaskCohorts) -> Option<String> {
    let task_id = terminal_task_id(delivery)?;
    cohorts.get(&task_id).cloned()
}

fn terminal_task_id(delivery: &DeliverHookPayload) -> Option<String> {
    if delivery.caller.is_some() {
        return None;
    }
    let delivery_id = delivery.task_delivery_id.as_deref()?;
    for status in ["completed", "failed", "cancelled"] {
        let suffix = format!(":ready:{status}");
        if let Some(task_id) = delivery_id.strip_suffix(&suffix) {
            return Some(task_id.to_string());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn forwarded_answer(task_delivery_id: &str, request_id: &str) -> DeliverHookPayload {
        DeliverHookPayload {
            payloads: vec![DeliverPayload {
                input_responses: Some(vec![adam_protocol::InputResponse {
                    request_id: request_id.into(),
                    option_id: Some("approve".into()),
                    text: None,
                }]),
                ..Default::default()
            }],
            task_delivery_id: Some(task_delivery_id.into()),
            ..Default::default()
        }
    }

    #[test]
    fn only_the_own_parent_tasks_answer_to_a_held_request_reaches_the_hold() {
        let held = BTreeSet::from(["approval_call".to_string()]);
        let own = forwarded_answer("task_1:answer:digest", "approval_call");
        assert!(is_caller_task_answer(&own, Some("task_1"), &held));

        // An answer forwarded by another task, from another session.
        assert!(!is_caller_task_answer(&own, Some("task_2"), &held));
        assert!(!is_caller_task_answer(&own, None, &held));
        let alias = forwarded_answer("task_1x:answer:digest", "approval_call");
        assert!(!is_caller_task_answer(&alias, Some("task_1"), &held));
        let nested = forwarded_answer("task_1:answer:other:digest", "approval_call");
        assert!(!is_caller_task_answer(&nested, Some("task_1"), &held));
        let notice = forwarded_answer("task_1:ready:completed", "approval_call");
        assert!(!is_caller_task_answer(&notice, Some("task_1"), &held));

        // An answer for a different call, or for an approval that is no longer held (stale).
        let other_call = forwarded_answer("task_1:answer:digest", "approval_other");
        assert!(!is_caller_task_answer(&other_call, Some("task_1"), &held));
        assert!(!is_caller_task_answer(
            &own,
            Some("task_1"),
            &BTreeSet::new()
        ));

        // Only input responses: no text, task envelope, or caller override rides along.
        let mut with_text = own.clone();
        with_text.payloads[0].message = Some("also do this".into());
        assert!(!is_caller_task_answer(&with_text, Some("task_1"), &held));
        let mut with_caller = own.clone();
        with_caller.caller = Some(
            serde_json::from_value(serde_json::json!({
                "callId": "call", "subagentName": "agent",
                "replyTo": {"kind": "hook", "token": "hook"}
            }))
            .unwrap(),
        );
        assert!(!is_caller_task_answer(&with_caller, Some("task_1"), &held));
    }

    #[test]
    fn a_replayed_forwarded_answer_is_admitted_once() {
        let mut queue = SessionInputQueue::new();
        let answer = forwarded_answer("task_1:answer:digest", "approval_call");
        assert!(queue.enqueue_delivery(answer.clone()).is_some());
        assert!(queue.enqueue_delivery(answer).is_none());
    }

    #[test]
    fn native_receipts_follow_queue_coalescing_into_private_turn_input() {
        let mut queue = SessionInputQueue::new();
        let response = adam_protocol::InputResponse {
            request_id: "approval".into(),
            option_id: Some("approve".into()),
            text: None,
        };
        for event in ["event-a", "event-b"] {
            let admission = queue
                .enqueue_delivery(DeliverHookPayload {
                    auth: auth("responder"),
                    payloads: vec![DeliverPayload {
                        input_responses: Some(vec![response.clone()]),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .unwrap();
            queue.bind_native_receipt(
                admission.sequence,
                adam_protocol::AcceptedDeliveryReceipt::new("child".into(), event.into()).unwrap(),
                None,
            );
        }
        let Some(SessionInputSelection::Turn(selected)) = queue
            .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
            .unwrap()
        else {
            panic!("one coalesced turn")
        };
        assert_eq!(selected.sequences, vec![0, 1]);
        let input = selected.into_step_payload();
        let journal = serde_json::to_value(&input).unwrap();
        assert!(!journal["delivery"].to_string().contains("event-a"));
        let restored: super::super::turn_step_types::TurnStepPayload =
            serde_json::from_value(journal).unwrap();
        for (index, event) in ["event-a", "event-b"].into_iter().enumerate() {
            let group = restored.delivery.as_ref().unwrap().payloads[index]
                .approval_response_source_id
                .as_deref();
            let receipt = super::super::delivery_receipts::receipt_for_response(
                &restored.receipt_evidence,
                "child",
                group,
                &response,
            )
            .unwrap();
            assert_eq!(receipt.receipt_id, event);
        }
    }

    #[test]
    fn caller_supplied_approval_delivery_origins_are_cleared_before_admission() {
        let mut queue = SessionInputQueue::new();
        let accepted = queue
            .enqueue_delivery(DeliverHookPayload {
                payloads: vec![DeliverPayload {
                    approval_response_source_id: Some("forged-origin".into()),
                    extra: serde_json::from_value(
                        serde_json::json!({"approvalResponseSourceId":"forged-extra"}),
                    )
                    .unwrap(),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .unwrap();
        let queued = queue.delivery(accepted.sequence).unwrap();
        assert!(queued.payloads[0].approval_response_source_id.is_none());
        assert!(
            !queued.payloads[0]
                .extra
                .contains_key("approvalResponseSourceId")
        );
    }
    use adam_protocol::{
        AuthAttributeValue, ChannelDeliveryMetadata, ChannelDeliveryMetadataEntry,
        SessionAuthContext, TurnCaller, TurnReplyTo, UserContent,
    };

    #[test]
    fn a_responders_signin_callback_resumes_without_admitting_their_steering_text() {
        let mut queue = SessionInputQueue::new();
        let mut payload = authorization_payload("current-attempt");
        payload.message = Some(UserContent::text("Bob's next turn"));
        queue.enqueue_delivery(DeliverHookPayload {
            auth: Some(Some(slack_auth("bob"))),
            payloads: vec![payload],
            ..Default::default()
        });
        let held = TakeNextOptions {
            held_principal: Some(Some(slack_auth("alice"))),
            expected_attempt_ids: BTreeSet::from(["current-attempt".into()]),
            ..Default::default()
        };
        let Some(SessionInputSelection::Turn(answer)) =
            queue.take_next(&TaskCohorts::new(), &held).unwrap()
        else {
            panic!("current responder callback must be actionable")
        };
        assert!(answer.delivery.payloads[0].message.is_none());
        assert_eq!(
            authorization_attempt_id(&answer.delivery.payloads[0]).as_deref(),
            Some("current-attempt")
        );
        assert_eq!(queue.pending_count(), 1);
        assert!(
            queue
                .take_next(&TaskCohorts::new(), &held)
                .unwrap()
                .is_none()
        );
        let Some(SessionInputSelection::Turn(next)) = queue
            .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
            .unwrap()
        else {
            panic!("foreign text must remain available for its own turn")
        };
        assert_eq!(
            next.delivery.payloads[0].message,
            Some(UserContent::text("Bob's next turn"))
        );
        assert!(
            !next.delivery.payloads[0]
                .extra
                .contains_key("authorizationCallback")
        );
    }

    fn message(text: &str) -> DeliverHookPayload {
        DeliverHookPayload {
            payloads: vec![DeliverPayload {
                message: Some(UserContent::text(text)),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    fn auth(principal: &str) -> Option<Option<SessionAuthContext>> {
        Some(Some(SessionAuthContext {
            attributes: Default::default(),
            authenticator: "jwt".into(),
            issuer: None,
            principal_id: principal.into(),
            principal_type: "user".into(),
            subject: None,
        }))
    }

    /// eve's `slackAuth(principalId)`.
    fn slack_auth(principal_id: &str) -> SessionAuthContext {
        SessionAuthContext {
            attributes: [
                (
                    "scopes".to_string(),
                    AuthAttributeValue::Many(vec!["read".into()]),
                ),
                (
                    "team".to_string(),
                    AuthAttributeValue::One("support".into()),
                ),
            ]
            .into(),
            authenticator: "slack".into(),
            issuer: Some("workspace".into()),
            principal_id: principal_id.into(),
            principal_type: "user".into(),
            subject: Some(principal_id.into()),
        }
    }

    /// eve's `authenticatedDelivery(message, auth)`.
    fn authenticated_delivery(text: &str, auth: SessionAuthContext) -> DeliverHookPayload {
        DeliverHookPayload {
            auth: Some(Some(auth)),
            delivery_metadata: Some(vec![ChannelDeliveryMetadataEntry {
                metadata: ChannelDeliveryMetadata {
                    accepted_deployment_id: None,
                    channel_kind: "slack".into(),
                    channel_name: "slack".into(),
                    delivery_id: text.into(),
                    request_id: None,
                    request_trace_context: None,
                },
                payload_index: 0,
            }]),
            turn_policy: Some(TurnPolicy::Queue),
            ..message(text)
        }
    }

    /// eve's `authorizationCallbackPayload` (one payload, one attempt).
    fn authorization_payload(attempt_id: &str) -> DeliverPayload {
        DeliverPayload {
            extra: serde_json::from_value(serde_json::json!({
                "authorizationCallback": {
                    "attemptId": attempt_id,
                    "callback": { "method": "GET", "params": { "code": "abc" } },
                    "connectionName": "weather",
                },
            }))
            .unwrap(),
            ..Default::default()
        }
    }

    fn take_turn(queue: &mut SessionInputQueue) -> DeliverHookPayload {
        match queue
            .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
            .unwrap()
            .unwrap()
        {
            SessionInputSelection::Turn(turn) => turn.delivery,
            other => panic!("{other:?}"),
        }
    }

    fn caller(call_id: &str, task_id: Option<&str>) -> TurnCaller {
        TurnCaller {
            activity_observer: None,
            call_id: call_id.into(),
            subagent_name: "child".into(),
            task_id: task_id.map(str::to_string),
            reply_to: TurnReplyTo::Hook { token: "hk".into() },
        }
    }

    #[test]
    fn admits_a_key_once_after_consumption_and_preserves_the_recent_distinct_window() {
        let mut queue = SessionInputQueue::new();
        let keyed = |key: String| DeliverHookPayload {
            idempotency_key: Some(key),
            ..message("one")
        };
        for index in 0..1024 {
            assert!(queue.enqueue_delivery(keyed(index.to_string())).is_some());
            take_turn(&mut queue);
        }
        assert!(queue.enqueue_delivery(keyed("0".into())).is_none());
        assert!(queue.enqueue_delivery(keyed("1024".into())).is_some());
        take_turn(&mut queue);
        assert!(
            queue.enqueue_delivery(keyed("1".into())).is_none(),
            "duplicates must not refresh insertion order"
        );
        assert!(
            queue.enqueue_delivery(keyed("0".into())).is_some(),
            "oldest distinct key expires after1024 newer admissions"
        );
        let mut other = SessionInputQueue::new();
        assert!(other.enqueue_delivery(keyed("1".into())).is_some());
        assert!(other.enqueue_delivery(message("unkeyed")).is_some());
        assert!(other.enqueue_delivery(message("unkeyed")).is_some());
    }

    #[test]
    fn admits_deliveries_in_arrival_order() {
        let mut queue = SessionInputQueue::new();
        assert_eq!(queue.enqueue_delivery(message("a")).unwrap().sequence, 0);
        assert_eq!(queue.enqueue_delivery(message("b")).unwrap().sequence, 1);
        assert_eq!(queue.pending_count(), 2);
    }

    #[test]
    fn a_repeated_task_delivery_is_not_admitted_twice() {
        let mut queue = SessionInputQueue::new();
        let delivery = DeliverHookPayload {
            task_delivery_id: Some("task_1:ready:completed".into()),
            ..message("done")
        };
        assert!(queue.enqueue_delivery(delivery.clone()).is_some());
        assert!(queue.enqueue_delivery(delivery).is_none());
    }

    #[test]
    fn cancelling_a_task_drops_its_queued_notifications() {
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(DeliverHookPayload {
            task_delivery_id: Some("task_1:ready:completed".into()),
            ..message("done")
        });
        queue.enqueue_delivery(message("user"));
        queue.cancel_task("task_1");
        assert_eq!(queue.pending_count(), 1);
        assert!(queue.is_task_cancelled("task_1"));
        assert!(
            queue
                .enqueue_delivery(DeliverHookPayload {
                    task_delivery_id: Some("task_1:ready:failed".into()),
                    ..message("late")
                })
                .is_none()
        );
    }

    #[test]
    fn reopened_clear_suppression_rejects_old_task_notifications_and_preserves_user_delivery() {
        let state = serde_json::json!({"eve.workflowTool":{"version":3,"runs":[{
            "callId":"old-call","toolName":"research","lifetime":"session",
            "origin":{"turnId":"turn_0","stepIndex":0},"address":{"runId":"old-run","hookToken":"old-hook"},
            "task":{"taskId":"old","metadata":{"kind":"tool","name":"research"},"dispatchContext":{"auth":{"current":null,"initiator":null}},"resultDiscardedByClear":true}
        }]}});
        let reopened = serde_json::from_slice::<adam_protocol::JsonObject>(
            &serde_json::to_vec(&state).unwrap(),
        )
        .unwrap();
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(DeliverHookPayload {
            task_delivery_id: Some("old:ready:completed".into()),
            ..message("old")
        });
        queue.enqueue_delivery(message("fresh human"));
        queue
            .discard_cleared_task_notifications(Some(&reopened))
            .unwrap();
        assert_eq!(queue.pending_count(), 1);
        assert!(
            queue
                .enqueue_delivery(DeliverHookPayload {
                    task_delivery_id: Some("old:report:late".into()),
                    ..message("late")
                })
                .is_none()
        );
        assert!(
            queue
                .enqueue_delivery(DeliverHookPayload {
                    task_delivery_id: Some("fresh:ready:completed".into()),
                    ..message("new task")
                })
                .is_some()
        );
    }

    #[test]
    fn controls_are_selected_ahead_of_deferred_deliveries() {
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(message("a"));
        queue.enqueue_control(SessionControl::Compact);
        let selection = queue
            .take_next(
                &TaskCohorts::new(),
                &TakeNextOptions {
                    defer_deliveries: true,
                    ..Default::default()
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            selection,
            SessionInputSelection::Control(SessionControl::Compact)
        );
    }

    #[test]
    fn an_authorization_challenge_resumes_once_every_attempt_reported() {
        let mut queue = SessionInputQueue::new();
        let payload = |attempt: &str| DeliverPayload {
            extra: serde_json::from_value(
                serde_json::json!({ "authorizationCallback": { "attemptId": attempt } }),
            )
            .unwrap(),
            ..Default::default()
        };
        queue.enqueue_authorization(&[payload("a1")]);
        // A repeat for the same attempt is dropped.
        queue.enqueue_authorization(&[payload("a1")]);
        let expected: BTreeSet<String> = ["a1".to_string(), "a2".to_string()].into();
        let options = TakeNextOptions {
            expected_attempt_ids: expected.clone(),
            ..Default::default()
        };
        assert_eq!(
            queue.take_next(&TaskCohorts::new(), &options).unwrap(),
            None
        );
        queue.enqueue_authorization(&[payload("a2")]);
        let selection = queue
            .take_next(&TaskCohorts::new(), &options)
            .unwrap()
            .unwrap();
        match selection {
            SessionInputSelection::AuthorizationResume { payloads } => {
                assert_eq!(payloads.len(), 2)
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn stale_authorization_callbacks_are_dropped() {
        let mut queue = SessionInputQueue::new();
        queue.enqueue_authorization(&[DeliverPayload {
            extra: serde_json::from_value(
                serde_json::json!({ "authorizationCallback": { "attemptId": "old" } }),
            )
            .unwrap(),
            ..Default::default()
        }]);
        assert_eq!(
            queue
                .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
                .unwrap(),
            None
        );
        assert_eq!(queue.pending_count(), 0);
    }

    #[test]
    fn consecutive_deliveries_from_one_principal_coalesce_into_a_turn() {
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(DeliverHookPayload {
            auth: auth("u1"),
            ..message("a")
        });
        queue.enqueue_delivery(DeliverHookPayload {
            auth: auth("u1"),
            ..message("b")
        });
        queue.enqueue_delivery(DeliverHookPayload {
            auth: auth("u2"),
            ..message("c")
        });
        let selection = queue
            .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
            .unwrap()
            .unwrap();
        match selection {
            SessionInputSelection::Turn(turn) => {
                assert_eq!(turn.sequences, vec![0, 1]);
                assert_eq!(turn.delivery.payloads.len(), 2);
                assert!(!turn.handoff_eligible);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(queue.pending_count(), 1);
    }

    #[test]
    fn queued_workflow_answers_keep_distinct_public_responders_through_serialization() {
        for steering in [false, true] {
            let mut queue = SessionInputQueue::new();
            for id in ["alice", "bob"] {
                let delivery = DeliverHookPayload {
                    auth: if steering { None } else { auth("router") },
                    workflow_responder: Some(adam_protocol::ResponderIdentity::from(&slack_auth(
                        id,
                    ))),
                    ..message(id)
                };
                let replayed =
                    serde_json::from_value(serde_json::to_value(delivery).unwrap()).unwrap();
                queue.enqueue_delivery(replayed);
            }
            let mut restored = queue;
            for id in ["alice", "bob"] {
                let turn = if steering {
                    restored
                        .take_steering(&BTreeSet::from([0, 1]), None, None)
                        .unwrap()
                        .unwrap()
                        .delivery
                } else {
                    take_turn(&mut restored)
                };
                assert_eq!(turn.workflow_responder.unwrap().principal_id, id);
                assert_eq!(turn.payloads.len(), 1);
            }
            assert_eq!(restored.pending_count(), 0);
        }
    }

    /// eve `execution/session/next-input.test.ts`: "considers a sole pumped delivery an idle
    /// handoff candidate".
    #[test]
    fn a_lone_fresh_callerless_delivery_is_handoff_eligible() {
        let mut queue = SessionInputQueue::new();
        let admission = queue.enqueue_delivery(message("a")).unwrap();
        let selection = queue
            .take_next(
                &TaskCohorts::new(),
                &TakeNextOptions {
                    fresh_sequence: Some(admission.sequence),
                    ..Default::default()
                },
            )
            .unwrap()
            .unwrap();
        match selection {
            SessionInputSelection::Turn(turn) => assert!(turn.handoff_eligible),
            other => panic!("{other:?}"),
        }
    }

    /// eve `execution/session/next-input.test.ts`: "does not hand off the first delivery in a
    /// buffered burst". Two messages are already queued (as eve's scripted inbox has two reads
    /// buffered ahead of any pump), so the first taken is neither fresh nor alone.
    #[test]
    fn does_not_hand_off_the_first_delivery_in_a_buffered_burst() {
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(message("first"));
        queue.enqueue_delivery(message("second"));
        let selection = queue
            .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
            .unwrap()
            .unwrap();
        match selection {
            SessionInputSelection::Turn(turn) => {
                assert!(!turn.handoff_eligible);
                assert_eq!(
                    turn.delivery.payloads[0].message,
                    Some(UserContent::text("first"))
                );
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(queue.pending_count(), 1);
    }

    /// eve `execution/session/next-input.test.ts`: "batches adjacent queued deliveries with
    /// equivalent auth".
    #[test]
    fn batches_adjacent_queued_deliveries_with_equivalent_auth() {
        let auth = SessionAuthContext {
            attributes: [
                (
                    "scopes".to_string(),
                    AuthAttributeValue::Many(vec!["read".into(), "write".into()]),
                ),
                (
                    "team".to_string(),
                    AuthAttributeValue::One("support".into()),
                ),
            ]
            .into(),
            authenticator: "slack".into(),
            issuer: Some("workspace".into()),
            principal_id: "bob".into(),
            principal_type: "user".into(),
            subject: Some("bob-subject".into()),
        };
        let first = authenticated_delivery("first", auth.clone());
        let second = authenticated_delivery("second", auth.clone());
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(first.clone());
        queue.enqueue_delivery(second.clone());
        let selection = queue
            .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
            .unwrap()
            .unwrap();
        match selection {
            SessionInputSelection::Turn(turn) => {
                assert_eq!(turn.delivery.auth, Some(Some(auth)));
                assert_eq!(
                    content_payloads(&turn.delivery.payloads),
                    [first.payloads.clone(), second.payloads.clone()].concat()
                );
                let metadata = turn.delivery.delivery_metadata.expect("delivery metadata");
                assert_eq!(metadata.len(), 2);
                assert_eq!(metadata[0].payload_index, 0);
                assert_eq!(metadata[1].payload_index, 1);
                assert_eq!(metadata[1].metadata.delivery_id, "second");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(queue.pending_count(), 0);
    }

    /// eve `execution/session/next-input.test.ts`: "reports a sole conversation delivery with its
    /// single admission".
    #[test]
    fn reports_a_sole_conversation_delivery_with_its_single_admission() {
        let mut queue = SessionInputQueue::new();
        let delivery = message("continue on the accepting deployment");
        queue.enqueue_delivery(delivery.clone());
        let selection = queue
            .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
            .unwrap()
            .unwrap();
        match selection {
            SessionInputSelection::Turn(turn) => {
                assert_eq!(turn.delivery, delivery);
                assert!(!turn.handoff_eligible);
            }
            other => panic!("{other:?}"),
        }
    }

    /// eve `execution/session/next-input.test.ts`: "keeps different principals in FIFO turns
    /// without regrouping later messages".
    #[test]
    fn keeps_different_principals_in_fifo_turns_without_regrouping_later_messages() {
        let alice = slack_auth("alice");
        let bob = slack_auth("bob");
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(authenticated_delivery("alice-1", alice.clone()));
        queue.enqueue_delivery(authenticated_delivery("alice-2", alice.clone()));
        queue.enqueue_delivery(authenticated_delivery("bob", bob));
        queue.enqueue_delivery(authenticated_delivery("alice-3", alice));

        let first = take_turn(&mut queue);
        assert_eq!(first.payloads.len(), 2);
        assert_eq!(
            first.payloads[0].message,
            Some(UserContent::text("alice-1"))
        );
        assert_eq!(
            first.payloads[1].message,
            Some(UserContent::text("alice-2"))
        );

        let second = take_turn(&mut queue);
        assert_eq!(second.payloads[0].message, Some(UserContent::text("bob")));

        let third = take_turn(&mut queue);
        assert_eq!(
            third.payloads[0].message,
            Some(UserContent::text("alice-3"))
        );

        assert_eq!(queue.pending_count(), 0);
    }

    /// eve `execution/session/next-input.test.ts`: "does not batch when auth context changes: %j"
    /// (`authenticator`, `issuer`, `principalType`, `subject`, `attributes`).
    #[test]
    fn does_not_batch_when_auth_context_changes() {
        let base = slack_auth("alice");
        let variants: Vec<SessionAuthContext> = vec![
            SessionAuthContext {
                authenticator: "other".into(),
                ..base.clone()
            },
            SessionAuthContext {
                issuer: Some("other".into()),
                ..base.clone()
            },
            SessionAuthContext {
                principal_type: "service".into(),
                ..base.clone()
            },
            SessionAuthContext {
                subject: Some("other".into()),
                ..base.clone()
            },
            SessionAuthContext {
                attributes: [(
                    "scopes".to_string(),
                    AuthAttributeValue::Many(vec!["write".into()]),
                )]
                .into(),
                ..base.clone()
            },
        ];
        for changed in variants {
            let mut queue = SessionInputQueue::new();
            let first = authenticated_delivery("first", base.clone());
            let second = authenticated_delivery("second", changed);
            queue.enqueue_delivery(first.clone());
            queue.enqueue_delivery(second);
            let selection = queue
                .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
                .unwrap()
                .unwrap();
            match selection {
                SessionInputSelection::Turn(turn) => assert_eq!(turn.delivery, first),
                other => panic!("{other:?}"),
            }
            assert_eq!(queue.pending_count(), 1);
        }
    }

    /// eve `execution/session/next-input.test.ts`: "does not batch deliveries with auth %j"
    /// (`null`, `undefined`).
    #[test]
    fn does_not_batch_deliveries_with_missing_or_null_auth() {
        for auth in [None, Some(None)] {
            let mut queue = SessionInputQueue::new();
            let first = DeliverHookPayload {
                auth: auth.clone(),
                ..message("first")
            };
            let second = DeliverHookPayload {
                auth,
                ..message("second")
            };
            queue.enqueue_delivery(first.clone());
            queue.enqueue_delivery(second);
            let selection = queue
                .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
                .unwrap()
                .unwrap();
            match selection {
                SessionInputSelection::Turn(turn) => assert_eq!(turn.delivery, first),
                other => panic!("{other:?}"),
            }
            assert_eq!(queue.pending_count(), 1);
        }
    }

    /// eve `execution/session/next-input.test.ts`: "surfaces an authorization callback as its own
    /// instruction".
    #[test]
    fn surfaces_an_authorization_callback_as_its_own_instruction() {
        let mut queue = SessionInputQueue::new();
        let payload = authorization_payload("attempt-1");
        queue.enqueue_authorization(std::slice::from_ref(&payload));
        let expected: BTreeSet<String> = ["attempt-1".to_string()].into();
        let selection = queue
            .take_next(
                &TaskCohorts::new(),
                &TakeNextOptions {
                    expected_attempt_ids: expected,
                    ..Default::default()
                },
            )
            .unwrap()
            .unwrap();
        match selection {
            SessionInputSelection::AuthorizationResume { payloads } => {
                assert_eq!(payloads, vec![payload])
            }
            other => panic!("{other:?}"),
        }
    }

    /// eve `execution/session/next-input.test.ts`: "does not let buffered deliveries bypass a
    /// ready authorization callback".
    #[test]
    fn does_not_let_buffered_deliveries_bypass_a_ready_authorization_callback() {
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(message("later"));
        queue.enqueue_authorization(&[authorization_payload("attempt-1")]);
        let expected: BTreeSet<String> = ["attempt-1".to_string()].into();
        let selection = queue
            .take_next(
                &TaskCohorts::new(),
                &TakeNextOptions {
                    expected_attempt_ids: expected,
                    ..Default::default()
                },
            )
            .unwrap()
            .unwrap();
        assert!(matches!(
            selection,
            SessionInputSelection::AuthorizationResume { .. }
        ));
        assert_eq!(queue.pending_count(), 1);
    }

    /// eve `execution/session/next-input.test.ts`: "buffers task deliveries until the
    /// authorization callback arrives".
    #[test]
    fn buffers_task_deliveries_until_the_authorization_callback_arrives() {
        let mut queue = SessionInputQueue::new();
        queue.enqueue_delivery(message("deferred"));
        queue.enqueue_authorization(&[authorization_payload("attempt-1")]);
        let expected: BTreeSet<String> = ["attempt-1".to_string()].into();
        let selection = queue
            .take_next(
                &TaskCohorts::new(),
                &TakeNextOptions {
                    defer_deliveries: true,
                    expected_attempt_ids: expected,
                    ..Default::default()
                },
            )
            .unwrap()
            .unwrap();
        assert!(matches!(
            selection,
            SessionInputSelection::AuthorizationResume { .. }
        ));
        assert_eq!(queue.pending_count(), 1);
    }

    #[test]
    fn steering_selects_only_admitted_steerable_deliveries() {
        let mut queue = SessionInputQueue::new();
        let a = queue.enqueue_delivery(message("a")).unwrap().sequence;
        let b = queue
            .enqueue_delivery(DeliverHookPayload {
                turn_policy: Some(TurnPolicy::Queue),
                ..message("b")
            })
            .unwrap()
            .sequence;
        let admitted: BTreeSet<u64> = [a, b].into();
        let selection = queue.take_steering(&admitted, None, None).unwrap().unwrap();
        assert_eq!(selection.sequences, vec![a]);
        assert_eq!(queue.pending_count(), 1);
    }

    #[test]
    fn foreign_text_waits_while_owner_claims_refresh_and_steer() {
        let owner = auth("alice").unwrap().unwrap();
        let mut queue = SessionInputQueue::new();
        let foreign = queue
            .enqueue_delivery(DeliverHookPayload {
                auth: auth("bob"),
                ..message("Bob later")
            })
            .unwrap()
            .sequence;
        let mut refreshed = owner.clone();
        refreshed
            .attributes
            .insert("role".into(), AuthAttributeValue::One("new".into()));
        let mine = queue
            .enqueue_delivery(DeliverHookPayload {
                auth: Some(Some(refreshed.clone())),
                ..message("Alice now")
            })
            .unwrap()
            .sequence;
        let selected = queue
            .take_steering(&[foreign, mine].into(), None, Some(&owner))
            .unwrap()
            .unwrap();
        assert_eq!(selected.sequences, vec![mine]);
        assert_eq!(selected.delivery.auth, Some(Some(refreshed)));
        assert_eq!(
            queue.delivery(foreign).unwrap().payloads[0].message,
            Some(adam_protocol::UserContent::text("Bob later"))
        );
    }

    #[test]
    fn another_speakers_text_waits_for_a_running_or_held_turn_to_end() {
        let spoken = |speaker: Option<&str>| {
            let mut auth = auth("conversation").unwrap().unwrap();
            if let Some(speaker) = speaker {
                auth.attributes.insert(
                    "studio_speaker_id".into(),
                    AuthAttributeValue::One(speaker.into()),
                );
            }
            auth
        };
        for (running, other) in [
            (None, Some("bob")),
            (Some("bob"), None),
            (Some("bob"), Some("carol")),
        ] {
            let mut queue = SessionInputQueue::new();
            let theirs = queue
                .enqueue_delivery(DeliverHookPayload {
                    auth: Some(Some(spoken(other))),
                    ..message("another person")
                })
                .unwrap()
                .sequence;
            let held = TakeNextOptions {
                held_principal: Some(Some(spoken(running))),
                ..Default::default()
            };
            assert!(
                queue
                    .take_next(&TaskCohorts::new(), &held)
                    .unwrap()
                    .is_none()
            );
            let own = queue
                .enqueue_delivery(DeliverHookPayload {
                    auth: Some(Some(spoken(running))),
                    ..message("same person")
                })
                .unwrap()
                .sequence;
            let steering = queue
                .take_steering(&[theirs, own].into(), None, Some(&spoken(running)))
                .unwrap()
                .unwrap();
            assert_eq!(steering.sequences, vec![own]);
            assert_eq!(steering.delivery.auth, Some(Some(spoken(running))));
            assert_eq!(
                take_turn(&mut queue).auth,
                Some(Some(spoken(other))),
                "the waiting text starts a turn as the person who wrote it"
            );
        }
    }

    #[test]
    fn only_a_recorded_choice_takes_another_speakers_text_into_the_turn() {
        let owner = auth("conversation").unwrap().unwrap();
        let mut bob = owner.clone();
        bob.attributes.insert(
            "studio_speaker_id".into(),
            AuthAttributeValue::One("bob".into()),
        );
        let queued = |from: &SessionAuthContext| {
            let mut queue = SessionInputQueue::new();
            let sequence = queue
                .enqueue_delivery(DeliverHookPayload {
                    auth: Some(Some(from.clone())),
                    ..message("text")
                })
                .unwrap()
                .sequence;
            (queue, BTreeSet::from([sequence]))
        };
        let options = |speakers| TakeNextOptions {
            held_principal: Some(Some(owner.clone())),
            speakers,
            ..Default::default()
        };
        let cohorts = TaskCohorts::new();
        for (from, differs) in [(&owner, false), (&bob, true)] {
            let (queue, admitted) = queued(from);
            assert_eq!(
                queue.steering_depends_on_speakers(&admitted, None, Some(&owner)),
                differs
            );
            assert_eq!(
                queue.next_depends_on_speakers(
                    &cohorts,
                    &options(Speakers::Apart),
                    None,
                    &BTreeSet::new()
                ),
                differs
            );
            for speakers in [Speakers::Apart, Speakers::Together] {
                let taken = !differs || speakers == Speakers::Together;
                let (mut queue, admitted) = queued(from);
                assert_eq!(
                    queue.has_steering_message(&admitted, None, Some(&owner), speakers),
                    taken
                );
                let steering = queue
                    .take_steering_with(&admitted, None, Some(&owner), speakers)
                    .unwrap();
                let (mut queue, _) = queued(from);
                let next =
                    queue
                        .take_next(&cohorts, &options(speakers))
                        .unwrap()
                        .map(|selection| match selection {
                            SessionInputSelection::Turn(selection) => selection,
                            other => panic!("a text starts a turn: {other:?}"),
                        });
                for selection in [steering, next] {
                    assert_eq!(selection.is_some(), taken);
                    if let Some(selection) = selection {
                        assert_eq!(selection.recorded_together, differs);
                        assert_eq!(selection.delivery.auth, Some(Some(from.clone())));
                    }
                }
            }
        }
    }

    #[test]
    fn foreign_structured_answers_are_split_from_their_queued_message() {
        let owner = auth("alice").unwrap().unwrap();
        let mut queue = SessionInputQueue::new();
        let incoming = DeliverHookPayload {
            auth: auth("bob"),
            payloads: vec![DeliverPayload {
                message: Some(adam_protocol::UserContent::text("Bob later")),
                input_responses: Some(vec![adam_protocol::InputResponse {
                    request_id: "current".into(),
                    option_id: Some("approve".into()),
                    text: None,
                }]),
                ..Default::default()
            }],
            ..Default::default()
        };
        let sequence = queue.enqueue_delivery(incoming).unwrap().sequence;
        let selected = queue
            .take_steering(&[sequence].into(), None, Some(&owner))
            .unwrap()
            .unwrap();
        assert_eq!(selected.delivery.auth, auth("bob"));
        assert!(selected.delivery.payloads[0].message.is_none());
        assert_eq!(
            selected.delivery.payloads[0]
                .input_responses
                .as_ref()
                .unwrap()[0]
                .request_id,
            "current"
        );
        let later = queue.delivery(sequence).expect("foreign message retained");
        assert_eq!(
            later.payloads[0].message,
            Some(adam_protocol::UserContent::text("Bob later"))
        );
        assert!(later.payloads[0].input_responses.is_none());
    }

    #[test]
    fn a_parked_human_wait_keeps_foreign_text_queued_and_admits_responder_answers() {
        let owner = auth("alice").unwrap().unwrap();
        let mut queue = SessionInputQueue::new();
        let sequence = queue
            .enqueue_delivery(DeliverHookPayload {
                auth: auth("bob"),
                ..message("Bob later")
            })
            .unwrap()
            .sequence;
        let held = TakeNextOptions {
            held_principal: Some(Some(owner)),
            ..Default::default()
        };
        assert!(
            queue
                .take_next(&TaskCohorts::new(), &held)
                .unwrap()
                .is_none()
        );
        queue.enqueue_delivery(DeliverHookPayload {
            auth: auth("bob"),
            payloads: vec![DeliverPayload {
                input_responses: Some(vec![adam_protocol::InputResponse {
                    request_id: "current".into(),
                    option_id: None,
                    text: Some("answer".into()),
                }]),
                ..Default::default()
            }],
            ..Default::default()
        });
        let Some(SessionInputSelection::Turn(selected)) =
            queue.take_next(&TaskCohorts::new(), &held).unwrap()
        else {
            panic!("response must be admitted")
        };
        assert_eq!(selected.delivery.auth, auth("bob"));
        assert!(queue.delivery(sequence).is_some());
        assert_eq!(
            take_turn(&mut queue).payloads[0].message,
            Some(adam_protocol::UserContent::text("Bob later"))
        );
    }

    #[test]
    fn a_delivery_from_another_caller_never_steers() {
        let delivery = DeliverHookPayload {
            caller: Some(caller("other", None)),
            ..message("a")
        };
        assert!(!is_steering_delivery(&delivery, Some("mine")));
        assert!(is_steering_delivery(&delivery, Some("other")));
        assert!(is_steering_delivery(&message("a"), Some("mine")));
        assert!(!is_steering_delivery(
            &DeliverHookPayload {
                task_delivery_id: Some("task_1".into()),
                ..message("a")
            },
            None
        ));
    }

    /// eve `execution/session/next-input.test.ts`: "discards a held completion when session
    /// cancellation records the remaining task". eve exercises this through
    /// `applySessionCancellation` with a mocked `cancelAllIndexedSessionTasksStep`; adam's
    /// `apply_session_cancellation` (`admission.rs`) is not mockable, so this tests the queue
    /// method it now calls, `discard_stale_notifications`, directly with the session state shape
    /// cancellation leaves behind: a task whose outcome is already recorded even though the
    /// queue never observed a "ready" notification settle its cohort. This is the bug the row's
    /// history already flags for a sibling case ("releases a cohort when cancellation is already
    /// recorded without waiting for its echo"): adam's `apply_session_cancellation` called
    /// `cancel_all_indexed_session_tasks` but never purged the queue's own stale notification
    /// afterwards, unlike eve's `discardStaleNotifications`; fixed here by adding it.
    #[test]
    fn discards_a_held_completion_when_session_cancellation_records_the_remaining_task() {
        use adam_protocol::{SessionAuth, TaskMetadata, TaskResultOutput, TaskView, TaskViewState};
        use adam_tasks::workflow_tool_runs::{
            BackgroundWorkflowToolRun, TaskAgentDispatchContext, WorkflowTaskPayload,
            WorkflowToolRunAddress, WorkflowToolRunOrigin, record_workflow_task_view,
            register_workflow_tool_run,
        };

        let metadata = || TaskMetadata {
            kind: "subagent".into(),
            name: "worker".into(),
            extra: Default::default(),
        };
        let entry = BackgroundWorkflowToolRun {
            call_id: "task_0".into(),
            tool_name: "worker".into(),
            origin: WorkflowToolRunOrigin {
                turn_id: "turn-1".into(),
                step_index: 0,
                extra: Default::default(),
            },
            address: WorkflowToolRunAddress {
                run_id: "task_0".into(),
                hook_token: "task_0".into(),
                extra: Default::default(),
            },
            task: WorkflowTaskPayload {
                references: Vec::new(),
                receipt: None,
                task_id: "task_0".into(),
                metadata: metadata(),
                dispatch_context: TaskAgentDispatchContext {
                    auth: SessionAuth::default(),
                    dynamic_evaluation_state: None,
                    session_dynamic_subagent_selections: None,
                    turn_dynamic_subagent_selections: None,
                },
                activity_work_identity: None,
                cohort_id: Some("task_0".into()),
                outcome: None,
                extra: Default::default(),
            },
            extra: Default::default(),
        };
        let state = register_workflow_tool_run(None, entry.into()).expect("registers");
        // `cancelAllIndexedSessionTasksStep`/`cancel_all_indexed_session_tasks` records the
        // outcome directly on session state, independent of the queue's own notification.
        let state = record_workflow_task_view(
            state.as_ref(),
            &TaskView {
                task_id: "task_0".into(),
                metadata: metadata(),
                usage: None,
                state: TaskViewState::Completed {
                    last_output: TaskResultOutput {
                        output_type: Default::default(),
                        data: serde_json::json!("done"),
                    },
                },
            },
        )
        .expect("records");

        let mut queue = SessionInputQueue::new();
        // A "held" completion notification for task_0, queued before its cohort barrier
        // resolved.
        queue.enqueue_delivery(terminal("task_0", "completed"));
        queue.discard_stale_notifications(state.as_ref());

        assert_eq!(queue.pending_count(), 0);
    }

    #[test]
    fn a_ready_cohort_waits_for_its_last_sibling() {
        let mut queue = SessionInputQueue::new();
        let cohorts: TaskCohorts = [
            ("task_1".to_string(), "cohort".to_string()),
            ("task_2".to_string(), "cohort".to_string()),
        ]
        .into();
        queue.enqueue_delivery(DeliverHookPayload {
            task_delivery_id: Some("task_1:ready:completed".into()),
            ..message("one")
        });
        // `task_2` has not reported yet, so the cohort is still pending.
        assert_eq!(
            queue
                .take_next(&cohorts, &TakeNextOptions::default())
                .unwrap(),
            None
        );
        queue.enqueue_delivery(DeliverHookPayload {
            task_delivery_id: Some("task_2:ready:completed".into()),
            ..message("two")
        });
        let selection = queue
            .take_next(&cohorts, &TakeNextOptions::default())
            .unwrap()
            .unwrap();
        match selection {
            SessionInputSelection::Turn(turn) => assert_eq!(turn.sequences, vec![0, 1]),
            other => panic!("{other:?}"),
        }
    }

    /// eve `harness/tool-loop.test.ts`: "keeps a scheduled task session alive across individual
    /// results until all tasks settle" (input-queue half; the harness half is
    /// `adam-harness/src/tool_loop/tests/ported/task_delivery_policy.rs`). A result whose
    /// sibling is still pending is held under `cohort` and starts a turn under `auto`.
    #[test]
    fn keeps_a_scheduled_task_session_alive_across_individual_results_until_all_tasks_settle() {
        let mut queue = SessionInputQueue::new();
        let cohorts: TaskCohorts = [
            ("A".to_string(), "A".to_string()),
            ("B".to_string(), "A".to_string()),
        ]
        .into();
        queue.enqueue_delivery(DeliverHookPayload {
            task_delivery_id: Some("A:ready:completed".into()),
            ..message("A completed")
        });
        let policy = |policy| TakeNextOptions {
            task_delivery_policy: Some(policy),
            ..Default::default()
        };
        assert_eq!(
            queue
                .take_next(&cohorts, &policy(TaskDeliveryPolicy::Cohort))
                .unwrap(),
            None
        );
        assert!(matches!(
            queue
                .take_next(&cohorts, &policy(TaskDeliveryPolicy::Auto))
                .unwrap(),
            Some(SessionInputSelection::Turn(_))
        ));
    }

    fn auto() -> TakeNextOptions {
        TakeNextOptions {
            task_delivery_policy: Some(TaskDeliveryPolicy::Auto),
            ..Default::default()
        }
    }

    fn terminal(task_id: &str, status: &str) -> DeliverHookPayload {
        DeliverHookPayload {
            task_delivery_id: Some(format!("{task_id}:ready:{status}")),
            ..message(&format!("{task_id} {status}"))
        }
    }

    fn cohort_of(task_ids: &[&str]) -> TaskCohorts {
        task_ids
            .iter()
            .map(|task_id| (task_id.to_string(), task_ids[0].to_string()))
            .collect()
    }

    fn turn_payloads(selection: Option<SessionInputSelection>) -> Vec<DeliverPayload> {
        match selection {
            Some(SessionInputSelection::Turn(turn)) => content_payloads(&turn.delivery.payloads),
            other => panic!("expected a turn, got {other:?}"),
        }
    }

    // Cohort tests compare delivered content. Original-delivery provenance is checked by
    // the coalescing and admission regressions rather than changing those content fixtures.
    fn content_payloads(payloads: &[DeliverPayload]) -> Vec<DeliverPayload> {
        payloads
            .iter()
            .cloned()
            .map(|mut payload| {
                payload.approval_response_source_id = None;
                payload
            })
            .collect()
    }

    /// eve `execution/session/next-input.test.ts`: "auto wakes for a %s outcome while its
    /// cross-turn sibling remains unfinished" (`completed`, `failed`, `cancelled`), at the queue
    /// selection `nextTurnDelivery` delegates to.
    #[test]
    fn auto_wakes_for_an_outcome_while_its_cross_turn_sibling_remains_unfinished() {
        for status in ["completed", "failed", "cancelled"] {
            let mut queue = SessionInputQueue::new();
            let first = terminal("task_0", status);
            queue.enqueue_delivery(first.clone());
            assert_eq!(
                turn_payloads(
                    queue
                        .take_next(&cohort_of(&["task_0", "task_1"]), &auto())
                        .unwrap()
                ),
                first.payloads,
                "{status}"
            );
            assert_eq!(queue.pending_count(), 0, "{status}");
        }
    }

    /// eve `execution/session/next-input.test.ts`: "auto combines ready siblings without waiting
    /// for the remaining task".
    #[test]
    fn auto_combines_ready_siblings_without_waiting_for_the_remaining_task() {
        let mut queue = SessionInputQueue::new();
        let cohorts = cohort_of(&["task_0", "task_1", "task_2"]);
        let first = terminal("task_0", "completed");
        let second = terminal("task_1", "completed");
        queue.enqueue_delivery(first.clone());
        queue.enqueue_delivery(first.clone());
        queue.enqueue_delivery(second.clone());
        assert_eq!(
            turn_payloads(queue.take_next(&cohorts, &auto()).unwrap()),
            [first.payloads.clone(), second.payloads].concat()
        );
        assert_eq!(queue.pending_count(), 0);
        queue.enqueue_delivery(first);
        assert_eq!(queue.pending_count(), 0);
    }

    /// eve `execution/session/next-input.test.ts`: "auto preserves intervening user input and
    /// deferred delivery boundaries".
    #[test]
    fn auto_preserves_intervening_user_input_and_deferred_delivery_boundaries() {
        let mut queue = SessionInputQueue::new();
        let cohorts = cohort_of(&["task_0", "task_1", "task_2"]);
        let question = message("Alice checks the status.");
        let first = terminal("task_0", "completed");
        let second = terminal("task_1", "completed");
        queue.enqueue_delivery(first.clone());
        queue.enqueue_delivery(question.clone());
        queue.enqueue_delivery(second.clone());
        assert_eq!(
            turn_payloads(queue.take_next(&cohorts, &auto()).unwrap()),
            question.payloads
        );
        assert_eq!(
            queue
                .take_next(
                    &TaskCohorts::new(),
                    &TakeNextOptions {
                        defer_deliveries: true,
                        ..auto()
                    },
                )
                .unwrap(),
            None
        );
        assert_eq!(queue.pending_count(), 2);
        assert_eq!(
            turn_payloads(queue.take_next(&cohorts, &auto()).unwrap()),
            [first.payloads, second.payloads].concat()
        );
    }

    #[test]
    fn a_callers_own_task_echo_is_remembered() {
        let mut queue = SessionInputQueue::new();
        queue.remember_task("task_1");
        // The caller's own task id dedups its echo: the delivery is addressed by the task id
        // itself, not by a terminal `:ready:<status>` report.
        assert!(
            queue
                .enqueue_delivery(DeliverHookPayload {
                    caller: Some(caller("c1", Some("task_1"))),
                    ..message("echo")
                })
                .is_none()
        );
        // A terminal cohort report for the same task is a different delivery and is admitted.
        assert!(
            queue
                .enqueue_delivery(DeliverHookPayload {
                    task_delivery_id: Some("task_1:ready:completed".into()),
                    ..message("done")
                })
                .is_some()
        );
    }

    /// eve `execution/session/next-input.test.ts`: "keeps routed %s remainders behind the cohort
    /// barrier" (`completed`, `failed`, `cancelled`). A remainder `routeDeliverToChildren` leaves
    /// behind for a terminal task still counts toward its cohort, and unrelated input queued
    /// after it is serviced first while a sibling is outstanding.
    #[test]
    fn keeps_routed_remainders_behind_the_cohort_barrier() {
        for status in ["completed", "failed", "cancelled"] {
            let mut queue = SessionInputQueue::new();
            let cohorts = cohort_of(&["task_0", "task_1"]);
            let original = terminal("task_0", status);
            let admission = queue.enqueue_delivery(original.clone()).unwrap();
            let routed = DeliverHookPayload {
                task_delivery_id: original.task_delivery_id.clone(),
                ..message("task_0 routed")
            };
            queue.replace_delivery(admission.sequence, Some(routed.clone()));
            let waiting = message("still working");
            queue.enqueue_delivery(waiting.clone());

            let selection = queue
                .take_next(&cohorts, &TakeNextOptions::default())
                .unwrap();
            assert_eq!(turn_payloads(selection), waiting.payloads, "{status}");
            assert_eq!(queue.pending_count(), 1, "{status}");

            let last = terminal("task_1", "completed");
            queue.enqueue_delivery(last.clone());
            let selection = queue
                .take_next(&cohorts, &TakeNextOptions::default())
                .unwrap();
            assert_eq!(
                turn_payloads(selection),
                [routed.payloads.clone(), last.payloads].concat(),
                "{status}"
            );
            assert_eq!(queue.pending_count(), 0, "{status}");
        }
    }

    /// eve `execution/session/next-input.test.ts`: "services a %s while retaining incomplete
    /// cohorts" (an input-request or update notification, a report for another cohort, an unknown
    /// task, a plain user message, and a caller-addressed response). None of these count as the
    /// cohort's own terminal report, so all six are serviced ahead of it.
    #[test]
    fn services_a_boundary_while_retaining_incomplete_cohorts() {
        let boundaries: [(&str, DeliverHookPayload); 6] = [
            (
                "input request",
                DeliverHookPayload {
                    task_delivery_id: Some("task_2:input:request-1".into()),
                    ..terminal("task_2", "completed")
                },
            ),
            (
                "update",
                DeliverHookPayload {
                    task_delivery_id: Some("task_2:update:1".into()),
                    ..terminal("task_2", "completed")
                },
            ),
            ("other cohort", terminal("other-cohort", "completed")),
            ("unknown task", terminal("unknown-task", "completed")),
            ("user message", message("user direction")),
            (
                "caller",
                DeliverHookPayload {
                    caller: Some(caller("call", Some("task_2"))),
                    ..terminal("task_2", "completed")
                },
            ),
        ];
        for (name, boundary) in boundaries {
            let mut queue = SessionInputQueue::new();
            let mut cohorts = cohort_of(&["task_0", "task_1", "task_2", "task_3"]);
            cohorts.insert("other-cohort".to_string(), "other-cohort".to_string());
            let first = terminal("task_0", "completed");
            let second = terminal("task_1", "completed");
            let later = terminal("task_3", "completed");
            for delivery in [first, second, boundary.clone(), later] {
                queue.enqueue_delivery(delivery);
            }
            let selection = queue
                .take_next(&cohorts, &TakeNextOptions::default())
                .unwrap();
            assert_eq!(turn_payloads(selection), boundary.payloads, "{name}");
            assert_eq!(queue.pending_count(), 3, "{name}");
        }
    }

    /// eve `execution/session/next-input.test.ts`: "batches a whole cohort when every completion
    /// arrives after the active turn".
    #[test]
    fn batches_a_whole_cohort_when_every_completion_arrives_after_the_active_turn() {
        let mut queue = SessionInputQueue::new();
        let cohorts = cohort_of(&["task_0", "task_1", "task_2"]);
        let deliveries: Vec<DeliverHookPayload> = ["task_0", "task_1", "task_2"]
            .iter()
            .map(|task_id| terminal(task_id, "completed"))
            .collect();
        for delivery in &deliveries {
            queue.enqueue_delivery(delivery.clone());
        }
        let expected: Vec<DeliverPayload> = deliveries
            .iter()
            .flat_map(|delivery| delivery.payloads.clone())
            .collect();
        let selection = queue
            .take_next(&cohorts, &TakeNextOptions::default())
            .unwrap();
        assert_eq!(turn_payloads(selection), expected);
        assert_eq!(queue.pending_count(), 0);
    }

    /// eve `execution/session/next-input.test.ts`: "combines siblings across buffered deliveries
    /// from another cohort". A report for an unrelated cohort queued between two siblings does not
    /// block their combined report, since it is itself a terminal cohort report, not a boundary.
    #[test]
    fn combines_siblings_across_buffered_deliveries_from_another_cohort() {
        let mut queue = SessionInputQueue::new();
        let mut cohorts = cohort_of(&["task_0", "task_1"]);
        cohorts.insert("other-cohort".to_string(), "other-cohort".to_string());
        let first = terminal("task_0", "completed");
        let last = terminal("task_1", "completed");
        let other = terminal("other-cohort", "completed");
        for delivery in [&first, &other, &last] {
            queue.enqueue_delivery(delivery.clone());
        }
        let selection = queue
            .take_next(&cohorts, &TakeNextOptions::default())
            .unwrap();
        assert_eq!(
            turn_payloads(selection),
            [first.payloads, last.payloads].concat()
        );
        assert_eq!(queue.pending_count(), 1);
        let selection = queue
            .take_next(&cohorts, &TakeNextOptions::default())
            .unwrap();
        assert_eq!(turn_payloads(selection), other.payloads);
    }

    /// eve `execution/session/next-input.test.ts`: "services %s without releasing an incomplete
    /// cohort" (`clear`, `compact`, `reset`, `session-timeout`). A control input is always
    /// serviced ahead of a pending cohort and never consumes it.
    #[test]
    fn services_a_control_without_releasing_an_incomplete_cohort() {
        let controls = [
            (SessionControl::Clear, "clear"),
            (SessionControl::Compact, "compact"),
            (SessionControl::Reset, "reset"),
            (SessionControl::Expired, "session-timeout"),
        ];
        for (control, name) in controls {
            let mut queue = SessionInputQueue::new();
            let cohorts = cohort_of(&["task_0", "task_1"]);
            queue.enqueue_delivery(terminal("task_0", "completed"));
            queue.enqueue_control(control);
            let selection = queue
                .take_next(&cohorts, &TakeNextOptions::default())
                .unwrap()
                .unwrap();
            assert_eq!(selection, SessionInputSelection::Control(control), "{name}");
            assert_eq!(queue.pending_count(), 1, "{name}");
        }
    }

    /// eve `execution/session/next-input.test.ts`: "does not wait for a cancelled sibling whose
    /// notifications are discarded".
    #[test]
    fn does_not_wait_for_a_cancelled_sibling_whose_notifications_are_discarded() {
        let mut queue = SessionInputQueue::new();
        let cohorts = cohort_of(&["task_0", "task_1"]);
        let first = terminal("task_0", "completed");
        queue.enqueue_delivery(first.clone());
        queue.cancel_task("task_1");
        let selection = queue
            .take_next(&cohorts, &TakeNextOptions::default())
            .unwrap();
        assert_eq!(turn_payloads(selection), first.payloads);
        assert_eq!(queue.pending_count(), 0);
    }

    /// eve `execution/session/next-input.test.ts`: "releases a cohort when cancellation is
    /// already recorded without waiting for its echo". `session.cancel({ tasks: true })` records
    /// a cancelled task's terminal view directly on session state
    /// (`cancel_all_indexed_session_tasks`) without ever enqueueing a notification or calling
    /// `queue.cancel_task`, so the cohort must resolve from `resolved_task_ids` alone: this is
    /// what the `adam-tasks::cohorts::get_session_resolved_task_ids`/`TakeNextOptions
    /// ::resolved_task_ids` plumbing added while porting this case is for.
    #[test]
    fn releases_a_cohort_when_cancellation_is_already_recorded_without_waiting_for_its_echo() {
        let mut queue = SessionInputQueue::new();
        let cohorts = cohort_of(&["task_0", "task_1"]);
        let resolved_task_ids: BTreeSet<String> = ["task_1".to_string()].into();
        queue.enqueue_delivery(terminal("task_0", "completed"));
        let selection = queue
            .take_next(
                &cohorts,
                &TakeNextOptions {
                    resolved_task_ids,
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(matches!(selection, Some(SessionInputSelection::Turn(_))));
        assert_eq!(queue.pending_count(), 0);
    }

    /// eve `execution/session/next-input.test.ts`: "does not admit a second terminal notification
    /// with a different %s outcome" (`failed`, `cancelled`), in both arrival orders.
    #[test]
    fn does_not_admit_a_second_terminal_notification_with_a_different_outcome() {
        for status in ["failed", "cancelled"] {
            for (first, late) in [
                (terminal("task_0", "completed"), terminal("task_0", status)),
                (terminal("task_0", status), terminal("task_0", "completed")),
            ] {
                let mut queue = SessionInputQueue::new();
                assert!(queue.enqueue_delivery(first).is_some(), "{status}");
                assert!(queue.enqueue_delivery(late.clone()).is_none(), "{status}");
                assert_eq!(queue.pending_count(), 1, "{status}");
                assert!(
                    queue
                        .take_next(&TaskCohorts::new(), &TakeNextOptions::default())
                        .unwrap()
                        .is_some(),
                    "{status}"
                );
                assert!(queue.enqueue_delivery(late).is_none(), "{status}");
                assert_eq!(queue.pending_count(), 0, "{status}");
            }
        }
    }

    /// eve `execution/session/next-input.test.ts`: "ignores duplicate notifications while waiting
    /// for the last sibling".
    #[test]
    fn ignores_duplicate_notifications_while_waiting_for_the_last_sibling() {
        let mut queue = SessionInputQueue::new();
        let cohorts = cohort_of(&["task_0", "task_1"]);
        let first = terminal("task_0", "completed");
        let last = terminal("task_1", "completed");
        assert!(queue.enqueue_delivery(first.clone()).is_some());
        assert!(queue.enqueue_delivery(first.clone()).is_none());
        queue.enqueue_delivery(last.clone());
        let selection = queue
            .take_next(&cohorts, &TakeNextOptions::default())
            .unwrap();
        assert_eq!(
            turn_payloads(selection),
            [first.payloads, last.payloads].concat()
        );
    }

    /// eve `execution/session/next-input.test.ts`: "batches %s with successful siblings from the
    /// same cohort" (`failed`, `cancelled`).
    #[test]
    fn batches_a_terminal_status_with_successful_siblings_from_the_same_cohort() {
        for status in ["failed", "cancelled"] {
            let mut queue = SessionInputQueue::new();
            let cohorts = cohort_of(&["task_0", "task_1"]);
            let first = terminal("task_0", "completed");
            let terminal_sibling = terminal("task_1", status);
            queue.enqueue_delivery(first.clone());
            queue.enqueue_delivery(terminal_sibling.clone());
            let selection = queue
                .take_next(&cohorts, &TakeNextOptions::default())
                .unwrap();
            assert_eq!(
                turn_payloads(selection),
                [first.payloads, terminal_sibling.payloads].concat(),
                "{status}"
            );
            assert_eq!(queue.pending_count(), 0, "{status}");
        }
    }

    /// eve `execution/session/next-input.test.ts`: "batches an all-%s cohort into one report"
    /// (`failed`, `cancelled`).
    #[test]
    fn batches_an_all_terminal_cohort_into_one_report() {
        for status in ["failed", "cancelled"] {
            let mut queue = SessionInputQueue::new();
            let cohorts = cohort_of(&["task_0", "task_1"]);
            let first = terminal("task_0", status);
            let last = terminal("task_1", status);
            queue.enqueue_delivery(first.clone());
            queue.enqueue_delivery(last.clone());
            let selection = queue
                .take_next(&cohorts, &TakeNextOptions::default())
                .unwrap();
            assert_eq!(
                turn_payloads(selection),
                [first.payloads, last.payloads].concat(),
                "{status}"
            );
            assert_eq!(queue.pending_count(), 0, "{status}");
        }
    }

    /// eve `execution/session/next-input.test.ts`: "services ready authorization before a
    /// buffered completion batch". eve additionally asserts `routeDeliverToChildren` was called
    /// twice for the two pending completions before the authorization callback pre-empted them;
    /// that outer-loop composition is `nextTurnDelivery`'s own concern, not the queue's, and is
    /// covered where the whole loop runs (`tests/session_next_input.rs`), not duplicated here.
    #[test]
    fn services_ready_authorization_before_a_buffered_completion_batch() {
        let mut queue = SessionInputQueue::new();
        let cohorts = cohort_of(&["task_0", "task_1"]);
        queue.enqueue_delivery(terminal("task_0", "completed"));
        queue.enqueue_delivery(terminal("task_1", "completed"));
        queue.enqueue_authorization(&[DeliverPayload {
            extra: serde_json::from_value(
                serde_json::json!({ "authorizationCallback": { "attemptId": "attempt-1" } }),
            )
            .unwrap(),
            ..Default::default()
        }]);
        let expected: BTreeSet<String> = ["attempt-1".to_string()].into();
        let options = TakeNextOptions {
            expected_attempt_ids: expected,
            ..Default::default()
        };
        let selection = queue.take_next(&cohorts, &options).unwrap().unwrap();
        assert!(matches!(
            selection,
            SessionInputSelection::AuthorizationResume { .. }
        ));
        assert_eq!(queue.pending_count(), 2);
    }
}

#[cfg(test)]
mod browser_delivery_tests {
    use super::*;
    #[test]
    fn replayed_browser_delivery_starts_one_turn_and_reconstructs_on_replay() {
        let delivery = DeliverHookPayload {
            delivery_id: Some("browser:alice:operation1".into()),
            payloads: vec![DeliverPayload {
                message: Some(adam_protocol::UserContent::text("change")),
                ..Default::default()
            }],
            ..Default::default()
        };
        for _ in 0..2 {
            let mut queue = SessionInputQueue::new();
            assert!(queue.enqueue_delivery(delivery.clone()).is_some());
            assert!(queue.enqueue_delivery(delivery.clone()).is_none());
            assert_eq!(queue.pending_count(), 1);
        }
    }
}

fn project_origins(
    origins: &[super::delivery_state::DeliveryOrigin],
    indices: &[usize],
) -> Vec<super::delivery_state::DeliveryOrigin> {
    indices
        .iter()
        .enumerate()
        .filter_map(|(selected_index, prior)| {
            origins
                .iter()
                .find(|origin| origin.selected_index == *prior)
                .cloned()
                .map(|mut origin| {
                    origin.selected_index = selected_index;
                    origin
                })
        })
        .collect()
}
