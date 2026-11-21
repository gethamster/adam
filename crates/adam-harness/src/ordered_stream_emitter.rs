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
use crate::usage_handoff::{ProviderCallDescriptor, ProviderCallEmitFn};

const MAX_PENDING_EVENTS: usize = 64;
const MAX_PENDING_DELTA_CHARACTERS: usize = 64 * 1024;

struct PendingEmission {
    delta_characters: usize,
    delta_parts: Option<Vec<String>>,
    event: StreamEventBody,
    messages: Option<Vec<ModelMessage>>,
    source_events: usize,
    provider_calls: Option<Vec<ProviderCallDescriptor>>,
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
    provider_emit: Option<ProviderCallEmitFn>,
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
        Self::with_dispatch(emit_fn, None, max_pending_events)
    }

    pub(crate) fn with_provider_dispatch(
        emit_fn: HarnessEmitFn,
        provider_emit: Option<ProviderCallEmitFn>,
    ) -> Arc<Self> {
        Self::with_dispatch(emit_fn, provider_emit, MAX_PENDING_EVENTS)
    }

    fn with_dispatch(
        emit_fn: HarnessEmitFn,
        provider_emit: Option<ProviderCallEmitFn>,
        max_pending_events: usize,
    ) -> Arc<Self> {
        assert!(
            max_pending_events >= 1,
            "maxPendingEvents must be a positive integer."
        );
        Arc::new(Self {
            emit_fn,
            provider_emit,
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

    /// The pump's original failure; reading it does not change producer-error precedence.
    pub(crate) fn failure(&self) -> Option<HarnessError> {
        self.state.lock().failure.clone()
    }

    fn has_capacity(state: &State, max_pending_events: usize) -> bool {
        state.pending_source_events < max_pending_events
            && state.pending_delta_characters < MAX_PENDING_DELTA_CHARACTERS
    }

    /// Starts the pump when it is idle. Returns `true` when this call started it, so `emit` can
    /// hand the executor a turn before queueing the next event.
    fn spawn_pump(self: &Arc<Self>) -> bool {
        {
            let mut state = self.state.lock();
            if state.pumping || state.failure.is_some() {
                return false;
            }
            state.pumping = true;
        }
        let emitter = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let mut next = {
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
                let provider_calls = next.provider_calls.take();
                let event = materialize_event(next);
                let result = match provider_calls {
                    Some(calls) => match &emitter.provider_emit {
                        Some(emit) => emit(calls, event, messages).await,
                        None => Err(HarnessError::message(
                            "Native provider-call publication is unavailable.",
                        )),
                    },
                    None => (emitter.emit_fn)(event, messages).await,
                };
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
        true
    }

    pub fn emit(
        self: &Arc<Self>,
        event: StreamEventBody,
        messages: Option<Vec<ModelMessage>>,
    ) -> impl std::future::Future<Output = HarnessResult<()>> + Send + '_ {
        self.emit_internal(event, messages, None)
    }

    pub(crate) fn emit_provider_call(
        self: &Arc<Self>,
        calls: Vec<ProviderCallDescriptor>,
        event: StreamEventBody,
        messages: Option<Vec<ModelMessage>>,
    ) -> impl std::future::Future<Output = HarnessResult<()>> + Send + '_ {
        self.emit_internal(event, messages, Some(calls))
    }

    async fn emit_internal(
        self: &Arc<Self>,
        event: StreamEventBody,
        messages: Option<Vec<ModelMessage>>,
        provider_calls: Option<Vec<ProviderCallDescriptor>>,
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
                Some(last) if provider_calls.is_none() && last.provider_calls.is_none() => {
                    merge_adjacent_emissions(last, &event, messages.as_ref())
                }
                _ => false,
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
                    provider_calls,
                });
            }
            state.pending_delta_characters += delta_len;
            state.pending_source_events += 1;
            !Self::has_capacity(&state, self.max_pending_events)
        };
        let started_pump = self.spawn_pump();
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
        let outcome = {
            let state = self.state.lock();
            match &state.failure {
                Some(failure) => Err(failure.clone()),
                None => Ok(()),
            }
        };
        // eve's `void pump()` starts dispatching in the same microtask as `emit`, so adjacent
        // deltas coalesce only behind a write that is genuinely in flight. tokio has to schedule
        // the pump task instead, so hand it a turn once this call started it — otherwise every
        // delta produced before the caller's next await point folds into one durable write. The
        // yield comes after the failure read, so (like eve) `emit` never reports a failure its
        // own event caused.
        if started_pump && outcome.is_ok() {
            tokio::task::yield_now().await;
        }
        outcome
    }

    /// Closes the emitter and waits for the queue to drain.
    pub async fn close_and_drain(self: &Arc<Self>) -> HarnessResult<()> {
        self.state.lock().close_requested = true;
        let _ = self.spawn_pump();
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

#[cfg(test)]
mod tests {
    //! Port of `harness/ordered-stream-emitter.test.ts`.
    //!
    //! eve's `void pump()` starts the sink write in the same microtask as `emit`; tokio's
    //! `spawn` needs the executor to schedule the pump task, so the tests yield once after the
    //! first emit to reach the same "a write is in flight" state.

    use super::*;
    use adam_protocol::{
        ActionInputAppendedData, ActionPartialData, ActionResultData, ActionResultStatus,
        AssistantStepFinishReason, JsonValue, MessageAppendedData, MessageCompletedData,
        ReasoningAppendedData, RuntimeActionResult, ToolResultActionResult, ToolResultKind,
    };
    use std::sync::Arc as StdArc;
    use tokio::sync::oneshot;
    use tokio::task::yield_now;

    fn message_at(delta: &str, step_index: u64) -> StreamEventBody {
        StreamEventBody::MessageAppended(MessageAppendedData {
            message_delta: delta.into(),
            sequence: 1,
            step_index,
            turn_id: "turn_1".into(),
        })
    }

    fn message(delta: &str) -> StreamEventBody {
        message_at(delta, 0)
    }

    fn reasoning(delta: &str) -> StreamEventBody {
        StreamEventBody::ReasoningAppended(ReasoningAppendedData {
            reasoning_delta: delta.into(),
            sequence: 1,
            step_index: 0,
            turn_id: "turn_1".into(),
        })
    }

    fn tool_result(call_id: &str, output: &str) -> ToolResultActionResult {
        ToolResultActionResult {
            parent_call_id: None,
            call_id: call_id.into(),
            is_error: None,
            kind: ToolResultKind,
            output: JsonValue::String(output.into()),
            tool_name: "progress".into(),
        }
    }

    fn partial(call_id: &str, output: &str) -> StreamEventBody {
        StreamEventBody::ActionPartial(ActionPartialData {
            presentation: None,
            result: tool_result(call_id, output),
            sequence: 1,
            step_index: 0,
            turn_id: "turn_1".into(),
        })
    }

    fn input(call_id: &str, delta: &str) -> StreamEventBody {
        StreamEventBody::ActionInputAppended(ActionInputAppendedData {
            call_id: call_id.into(),
            input_text_delta: delta.into(),
            sequence: 1,
            step_index: 0,
            tool_name: "render".into(),
            turn_id: "turn_1".into(),
        })
    }

    /// Sink that records every event and blocks the first write until a signal fires.
    struct Recorder {
        events: StdArc<Mutex<Vec<StreamEventBody>>>,
        gate: StdArc<Mutex<Option<oneshot::Receiver<()>>>>,
    }

    impl Recorder {
        fn new() -> (StdArc<Self>, oneshot::Sender<()>) {
            let (tx, rx) = oneshot::channel();
            (
                StdArc::new(Self {
                    events: StdArc::new(Mutex::new(Vec::new())),
                    gate: StdArc::new(Mutex::new(Some(rx))),
                }),
                tx,
            )
        }

        fn emit_fn(self: &StdArc<Self>) -> HarnessEmitFn {
            let recorder = StdArc::clone(self);
            Arc::new(move |event, _messages| {
                let recorder = StdArc::clone(&recorder);
                Box::pin(async move {
                    let first = {
                        let mut events = recorder.events.lock();
                        events.push(event);
                        events.len() == 1
                    };
                    let gate = if first {
                        recorder.gate.lock().take()
                    } else {
                        None
                    };
                    if let Some(gate) = gate {
                        let _ = gate.await;
                    }
                    Ok(())
                })
            })
        }

        fn events(&self) -> Vec<StreamEventBody> {
            self.events.lock().clone()
        }

        fn len(&self) -> usize {
            self.events.lock().len()
        }
    }

    #[tokio::test]
    async fn keeps_consuming_while_a_write_is_active_and_preserves_the_latest_event_payload() {
        let (recorder, gate) = Recorder::new();
        let emitter = OrderedStreamEmitter::new(recorder.emit_fn());

        emitter.emit(message("A"), None).await.unwrap();
        emitter.emit(message("B"), None).await.unwrap();
        emitter.emit(message("C"), None).await.unwrap();

        assert_eq!(recorder.len(), 1);
        gate.send(()).unwrap();
        emitter.close_and_drain().await.unwrap();

        assert_eq!(recorder.events(), vec![message("A"), message("BC")]);
    }

    #[tokio::test]
    async fn coalesces_adjacent_deltas_without_content_level_boundaries() {
        let (recorder, gate) = Recorder::new();
        let emitter = OrderedStreamEmitter::new(recorder.emit_fn());

        emitter.emit(message("A"), None).await.unwrap();
        emitter.emit(message(" abandoned"), None).await.unwrap();
        emitter.emit(message("Replacement"), None).await.unwrap();
        emitter.emit(message(" complete"), None).await.unwrap();

        gate.send(()).unwrap();
        emitter.close_and_drain().await.unwrap();

        assert_eq!(
            recorder.events(),
            vec![message("A"), message(" abandonedReplacement complete")]
        );
    }

    #[tokio::test]
    async fn coalesces_adjacent_input_deltas_for_the_same_tool_call() {
        let (recorder, gate) = Recorder::new();
        let emitter = OrderedStreamEmitter::new(recorder.emit_fn());

        emitter.emit(message("A"), None).await.unwrap();
        emitter.emit(input("call_1", "{"), None).await.unwrap();
        emitter
            .emit(input("call_1", "\"title\":"), None)
            .await
            .unwrap();
        emitter
            .emit(input("call_1", "\"Hello\"}"), None)
            .await
            .unwrap();
        emitter.emit(input("call_2", "{}"), None).await.unwrap();

        gate.send(()).unwrap();
        emitter.close_and_drain().await.unwrap();

        assert_eq!(
            recorder.events(),
            vec![
                message("A"),
                input("call_1", "{\"title\":\"Hello\"}"),
                input("call_2", "{}"),
            ]
        );
    }

    #[tokio::test]
    async fn treats_other_event_types_and_stream_coordinates_as_ordering_barriers() {
        let (recorder, gate) = Recorder::new();
        let emitter = OrderedStreamEmitter::new(recorder.emit_fn());
        let completed = StreamEventBody::MessageCompleted(MessageCompletedData {
            finish_reason: AssistantStepFinishReason::Stop,
            message: Some("CD".into()),
            sequence: 1,
            step_index: 1,
            turn_id: "turn_1".into(),
        });

        emitter.emit(message("A"), None).await.unwrap();
        emitter.emit(message("B"), None).await.unwrap();
        emitter.emit(message_at("C", 1), None).await.unwrap();
        emitter.emit(message_at("D", 1), None).await.unwrap();
        emitter.emit(reasoning("R"), None).await.unwrap();
        emitter.emit(reasoning("S"), None).await.unwrap();
        emitter.emit(completed.clone(), None).await.unwrap();

        gate.send(()).unwrap();
        emitter.close_and_drain().await.unwrap();

        assert_eq!(
            recorder.events(),
            vec![
                message("A"),
                message("B"),
                message_at("CD", 1),
                reasoning("RS"),
                completed,
            ]
        );
    }

    #[tokio::test]
    async fn keeps_the_newest_adjacent_partial_for_each_call_and_preserves_terminal_barriers() {
        let (recorder, gate) = Recorder::new();
        let emitter = OrderedStreamEmitter::new(recorder.emit_fn());
        let result = StreamEventBody::ActionResult(ActionResultData {
            task: None,
            error: None,
            presentation: None,
            result: RuntimeActionResult::ToolResult(tool_result("call_1", "done")),
            sequence: 1,
            status: ActionResultStatus::Completed,
            step_index: 0,
            turn_id: "turn_1".into(),
        });

        emitter
            .emit(partial("call_1", "first"), None)
            .await
            .unwrap();
        yield_now().await;
        emitter
            .emit(partial("call_1", "second"), None)
            .await
            .unwrap();
        emitter
            .emit(partial("call_2", "first"), None)
            .await
            .unwrap();
        emitter
            .emit(partial("call_2", "second"), None)
            .await
            .unwrap();
        emitter.emit(result.clone(), None).await.unwrap();
        emitter.emit(partial("call_1", "late"), None).await.unwrap();

        gate.send(()).unwrap();
        emitter.close_and_drain().await.unwrap();

        assert_eq!(
            recorder.events(),
            vec![
                partial("call_1", "first"),
                partial("call_1", "second"),
                partial("call_2", "second"),
                result,
                partial("call_1", "late"),
            ]
        );
    }

    #[tokio::test]
    async fn surfaces_sink_failures_from_close_and_later_emissions() {
        let emitter = OrderedStreamEmitter::new(Arc::new(|_event, _messages| {
            Box::pin(async {
                Err(HarnessError::StreamWrite {
                    message: "durable write failed".into(),
                })
            })
        }));

        emitter.emit(message("A"), None).await.unwrap();

        let closed = emitter.close_and_drain().await;
        assert!(matches!(
            closed,
            Err(HarnessError::StreamWrite { ref message }) if message == "durable write failed"
        ));
        let later = emitter.emit(message("B"), None).await;
        assert!(matches!(
            later,
            Err(HarnessError::StreamWrite { ref message }) if message == "durable write failed"
        ));
        assert!(emitter.failure_signal.is_cancelled());
    }

    #[tokio::test]
    async fn rejects_emissions_after_closing() {
        let emitter =
            OrderedStreamEmitter::new(Arc::new(|_event, _messages| Box::pin(async { Ok(()) })));

        emitter.close_and_drain().await.unwrap();

        assert!(matches!(
            emitter.emit(message("A"), None).await,
            Err(HarnessError::EmitterClosed)
        ));
    }

    #[tokio::test]
    async fn counts_merged_empty_deltas_toward_the_pending_event_limit() {
        let (recorder, gate) = Recorder::new();
        let emitter = OrderedStreamEmitter::with_max_pending_events(recorder.emit_fn(), 2);

        emitter.emit(message("A"), None).await.unwrap();
        emitter.emit(reasoning(""), None).await.unwrap();

        let limited = {
            let emitter = Arc::clone(&emitter);
            tokio::spawn(async move { emitter.emit(reasoning(""), None).await })
        };
        yield_now().await;
        yield_now().await;
        assert!(
            !limited.is_finished(),
            "the third emit must wait for capacity"
        );

        gate.send(()).unwrap();
        limited.await.unwrap().unwrap();
        emitter.close_and_drain().await.unwrap();
        assert_eq!(recorder.events(), vec![message("A"), reasoning("")]);
    }
}
