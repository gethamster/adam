//! Decouples model-stream consumption from the durable event sink while preserving FIFO
//! dispatch (`harness/ordered-stream-emitter.ts`). Adjacent append events and same-call tool
//! partials waiting behind the active write are folded together; every other event remains an
//! ordering barrier.

use std::collections::VecDeque;
use std::sync::Arc;

use adam_definitions::context::CancelToken;
use adam_protocol::{ModelMessage, StreamEventBody};
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::error::{HarnessError, HarnessResult};
use crate::types::HarnessEmitFn;

const MAX_PENDING_EVENTS: usize = 64;
const MAX_PENDING_DELTA_CHARACTERS: usize = 64 * 1024;

struct PendingEmission {
    delta_characters: usize,
    delta_parts: Option<Vec<String>>,
    event: StreamEventBody,
    messages: Option<Vec<ModelMessage>>,
    source_events: usize,
}

struct State {
    pending: VecDeque<PendingEmission>,
    close_requested: bool,
    pending_delta_characters: usize,
    pending_source_events: usize,
    failure: Option<HarnessError>,
    pumping: bool,
}

/// The ordered emitter: `emit` queues, a single pump drains in order.
pub struct OrderedStreamEmitter {
    emit_fn: HarnessEmitFn,
    state: Arc<Mutex<State>>,
    capacity: Arc<Notify>,
    idle: Arc<Notify>,
    max_pending_events: usize,
    /// Cancelled when a sink write fails, so the model stream consumer can stop early.
    pub failure_signal: CancelToken,
}

impl OrderedStreamEmitter {
    pub fn new(emit_fn: HarnessEmitFn) -> Arc<Self> {
        Self::with_max_pending_events(emit_fn, MAX_PENDING_EVENTS)
    }

    pub fn with_max_pending_events(emit_fn: HarnessEmitFn, max_pending_events: usize) -> Arc<Self> {
        assert!(
            max_pending_events >= 1,
            "maxPendingEvents must be a positive integer."
        );
        Arc::new(Self {
            emit_fn,
            state: Arc::new(Mutex::new(State {
                pending: VecDeque::new(),
                close_requested: false,
                pending_delta_characters: 0,
                pending_source_events: 0,
                failure: None,
                pumping: false,
            })),
            capacity: Arc::new(Notify::new()),
            idle: Arc::new(Notify::new()),
            max_pending_events,
            failure_signal: CancelToken::new(),
        })
    }

    /// The emit function for the stream consumer.
    pub fn emit_fn(self: &Arc<Self>) -> HarnessEmitFn {
        let emitter = Arc::clone(self);
        Arc::new(move |event, messages| {
            let emitter = Arc::clone(&emitter);
            Box::pin(async move { emitter.emit(event, messages).await })
        })
    }

    fn has_capacity(state: &State, max_pending_events: usize) -> bool {
        state.pending_source_events < max_pending_events
            && state.pending_delta_characters < MAX_PENDING_DELTA_CHARACTERS
    }

    fn spawn_pump(self: &Arc<Self>) {
        {
            let mut state = self.state.lock();
            if state.pumping || state.failure.is_some() {
                return;
            }
            state.pumping = true;
        }
        let emitter = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let next = {
                    let mut state = emitter.state.lock();
                    match state.pending.pop_front() {
                        None => {
                            state.pumping = false;
                            break;
                        }
                        Some(next) => {
                            state.pending_delta_characters -= next.delta_characters;
                            state.pending_source_events -= next.source_events;
                            if Self::has_capacity(&state, emitter.max_pending_events) {
                                emitter.capacity.notify_waiters();
                            }
                            next
                        }
                    }
                };
                let messages = next.messages.clone();
                let result = (emitter.emit_fn)(materialize_event(next), messages).await;
                if let Err(error) = result {
                    let mut state = emitter.state.lock();
                    if state.failure.is_none() {
                        state.failure = Some(error);
                        emitter.failure_signal.cancel();
                    }
                    state.pending.clear();
                    state.pending_delta_characters = 0;
                    state.pending_source_events = 0;
                    state.pumping = false;
                    emitter.capacity.notify_waiters();
                    break;
                }
            }
            emitter.idle.notify_waiters();
        });
    }

    pub async fn emit(
        self: &Arc<Self>,
        event: StreamEventBody,
        messages: Option<Vec<ModelMessage>>,
    ) -> HarnessResult<()> {
        let wait_for_capacity = {
            let mut state = self.state.lock();
            if let Some(failure) = &state.failure {
                return Err(failure.clone());
            }
            if state.close_requested {
                return Err(HarnessError::EmitterClosed);
            }
            let delta_len = append_delta(&event).map(|d| d.len()).unwrap_or(0);
            let merged = match state.pending.back_mut() {
                Some(last) => merge_adjacent_emissions(last, &event, messages.as_ref()),
                None => false,
            };
            if merged {
                let last = state.pending.back_mut().expect("just merged");
                last.delta_characters += delta_len;
                last.source_events += 1;
            } else {
                state.pending.push_back(PendingEmission {
                    delta_characters: delta_len,
                    delta_parts: None,
                    event,
                    messages,
                    source_events: 1,
                });
            }
            state.pending_delta_characters += delta_len;
            state.pending_source_events += 1;
            !Self::has_capacity(&state, self.max_pending_events)
        };
        self.spawn_pump();
        if wait_for_capacity {
            loop {
                let notified = self.capacity.notified();
                {
                    let state = self.state.lock();
                    if let Some(failure) = &state.failure {
                        return Err(failure.clone());
                    }
                    if Self::has_capacity(&state, self.max_pending_events) {
                        break;
                    }
                }
                notified.await;
            }
        }
        let state = self.state.lock();
        match &state.failure {
            Some(failure) => Err(failure.clone()),
            None => Ok(()),
        }
    }

    /// Closes the emitter and waits for the queue to drain.
    pub async fn close_and_drain(self: &Arc<Self>) -> HarnessResult<()> {
        self.state.lock().close_requested = true;
        self.spawn_pump();
        loop {
            let notified = self.idle.notified();
            {
                let state = self.state.lock();
                if let Some(failure) = &state.failure {
                    return Err(failure.clone());
                }
                if !state.pumping && state.pending.is_empty() {
                    return Ok(());
                }
            }
            notified.await;
        }
    }
}

fn merge_adjacent_emissions(
    left: &mut PendingEmission,
    right: &StreamEventBody,
    messages: Option<&Vec<ModelMessage>>,
) -> bool {
    let left_key = append_key(&left.event);
    let right_key = append_key(right);
    if left_key.is_some() || right_key.is_some() {
        if left_key.is_none() || left_key != right_key || !same_coordinates(&left.event, right) {
            return false;
        }
        let existing = append_delta(&left.event).unwrap_or_default();
        let parts = left.delta_parts.get_or_insert_with(|| vec![existing]);
        parts.push(append_delta(right).unwrap_or_default());
        left.event = right.clone();
        left.messages = messages.cloned();
        return true;
    }
    if let (
        StreamEventBody::ActionPartial(left_partial),
        StreamEventBody::ActionPartial(right_partial),
    ) = (&left.event, right)
    {
        if left_partial.result.call_id != right_partial.result.call_id {
            return false;
        }
        left.event = right.clone();
        left.messages = messages.cloned();
        return true;
    }
    false
}

fn append_key(event: &StreamEventBody) -> Option<String> {
    match event {
        StreamEventBody::MessageAppended(_) => Some("message.appended".into()),
        StreamEventBody::ReasoningAppended(_) => Some("reasoning.appended".into()),
        StreamEventBody::ActionInputAppended(data) => {
            Some(format!("action.input.appended:{}", data.call_id))
        }
        _ => None,
    }
}

fn append_delta(event: &StreamEventBody) -> Option<String> {
    match event {
        StreamEventBody::MessageAppended(data) => Some(data.message_delta.clone()),
        StreamEventBody::ReasoningAppended(data) => Some(data.reasoning_delta.clone()),
        StreamEventBody::ActionInputAppended(data) => Some(data.input_text_delta.clone()),
        _ => None,
    }
}

fn materialize_event(emission: PendingEmission) -> StreamEventBody {
    let Some(parts) = emission.delta_parts else {
        return emission.event;
    };
    let joined = parts.concat();
    match emission.event {
        StreamEventBody::MessageAppended(mut data) => {
            data.message_delta = joined;
            StreamEventBody::MessageAppended(data)
        }
        StreamEventBody::ReasoningAppended(mut data) => {
            data.reasoning_delta = joined;
            StreamEventBody::ReasoningAppended(data)
        }
        StreamEventBody::ActionInputAppended(mut data) => {
            data.input_text_delta = joined;
            StreamEventBody::ActionInputAppended(data)
        }
        other => other,
    }
}

fn coordinates(event: &StreamEventBody) -> Option<(u64, u64, &str)> {
    match event {
        StreamEventBody::MessageAppended(data) => {
            Some((data.sequence, data.step_index, &data.turn_id))
        }
        StreamEventBody::ReasoningAppended(data) => {
            Some((data.sequence, data.step_index, &data.turn_id))
        }
        StreamEventBody::ActionInputAppended(data) => {
            Some((data.sequence, data.step_index, &data.turn_id))
        }
        _ => None,
    }
}

fn same_coordinates(left: &StreamEventBody, right: &StreamEventBody) -> bool {
    coordinates(left) == coordinates(right)
}
