//! Interrupts generation without cancelling the turn or replaying local effects
//! (`harness/generation-steering.ts`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use adam_definitions::context::CancelToken;
use adam_protocol::StreamEventBody;

use crate::error::{HarnessError, HarnessResult};

#[derive(Clone)]
pub struct GenerationSteering {
    controller: CancelToken,
    steering: Option<CancelToken>,
    /// The token model calls and tool executions observe: turn abort or steering.
    pub signal: CancelToken,
    active: Arc<AtomicBool>,
    effects_started: Arc<AtomicBool>,
    output_started: Arc<AtomicBool>,
    /// eve's `steeringSignal.addEventListener("abort", onSteering)`: a correction that arrives
    /// while the model call is pending must interrupt it then, not at the next event. Dropping
    /// the last clone removes the listener (eve's `dispose`).
    _listener: Option<Arc<SteeringListener>>,
}

/// Aborts the steering listener task when the last [`GenerationSteering`] clone drops.
struct SteeringListener(tokio::task::AbortHandle);

impl Drop for SteeringListener {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl GenerationSteering {
    pub fn new(
        abort: Option<CancelToken>,
        steering: Option<CancelToken>,
        output_started: bool,
    ) -> Self {
        let controller = CancelToken::new();
        let signal = match (&steering, &abort) {
            (None, Some(abort)) => abort.clone(),
            (_, None) => controller.clone(),
            (Some(_), Some(abort)) => CancelToken::any([abort.clone(), controller.clone()]),
        };
        let mut generation = Self {
            controller,
            steering,
            signal,
            active: Arc::new(AtomicBool::new(false)),
            effects_started: Arc::new(AtomicBool::new(false)),
            output_started: Arc::new(AtomicBool::new(output_started)),
            _listener: None,
        };
        // Outside a runtime (synchronous unit tests) steering is still observed at `begin` and
        // `poll_steering`, the only points a non-async caller can reach anyway.
        if let (Some(steering), Ok(runtime)) = (
            generation.steering.clone(),
            tokio::runtime::Handle::try_current(),
        ) {
            let observer = generation.observer();
            let task = runtime.spawn(async move {
                steering.cancelled().await;
                observer.on_steering();
            });
            generation._listener = Some(Arc::new(SteeringListener(task.abort_handle())));
        }
        generation
    }

    /// A clone that shares this generation's state but not its listener, so the listener task
    /// holding it does not keep itself alive.
    fn observer(&self) -> Self {
        Self {
            controller: self.controller.clone(),
            steering: self.steering.clone(),
            signal: self.signal.clone(),
            active: Arc::clone(&self.active),
            effects_started: Arc::clone(&self.effects_started),
            output_started: Arc::clone(&self.output_started),
            _listener: None,
        }
    }

    pub fn interrupted(&self) -> bool {
        self.controller.is_cancelled()
    }

    pub fn output_started(&self) -> bool {
        self.output_started.load(Ordering::Acquire)
    }

    pub fn begin(&self) -> HarnessResult<()> {
        self.active.store(true, Ordering::Release);
        self.on_steering();
        self.check()
    }

    pub fn protect_tool_execution(&self) -> HarnessResult<()> {
        self.check()?;
        self.effects_started.store(true, Ordering::Release);
        Ok(())
    }

    pub fn before_event(&self, event: &StreamEventBody) -> HarnessResult<()> {
        if !self.active.load(Ordering::Acquire) {
            return Ok(());
        }
        self.check()?;
        // Streamed local input keeps this generation without marking assistant output begun.
        // Published requests and terminal events must also finish committing.
        if matches!(
            event,
            StreamEventBody::ActionInputAppended(_)
                | StreamEventBody::InputRequested(_)
                | StreamEventBody::StepFailed(_)
                | StreamEventBody::TurnCompleted(_)
        ) {
            self.effects_started.store(true, Ordering::Release);
        }
        let output = match event {
            StreamEventBody::MessageAppended(data) => !data.message_delta.is_empty(),
            StreamEventBody::MessageCompleted(data) => {
                data.message.as_ref().is_some_and(|m| !m.is_empty())
            }
            StreamEventBody::ResultCompleted(_) => true,
            _ => false,
        };
        if output {
            self.output_started.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Observes a steering request that arrived while the model stream was open.
    pub fn poll_steering(&self) {
        self.on_steering();
    }

    pub fn check(&self) -> HarnessResult<()> {
        if self.interrupted() {
            return Err(HarnessError::GenerationSteered);
        }
        Ok(())
    }

    fn on_steering(&self) {
        if self.active.load(Ordering::Acquire)
            && !self.effects_started.load(Ordering::Acquire)
            && !self.output_started.load(Ordering::Acquire)
            && self
                .steering
                .as_ref()
                .is_some_and(CancelToken::is_cancelled)
        {
            self.controller.cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::{
        ActionInputAppendedData, AssistantStepFinishReason, InputRequestedData,
        MessageAppendedData, MessageCompletedData, ReasoningAppendedData, StepFailedData,
        TurnCompletedData,
    };

    fn message_appended(delta: &str) -> StreamEventBody {
        StreamEventBody::MessageAppended(MessageAppendedData {
            message_delta: delta.into(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".into(),
        })
    }

    fn local_input() -> StreamEventBody {
        StreamEventBody::ActionInputAppended(ActionInputAppendedData {
            call_id: "save-1".into(),
            input_text_delta: "{\"contents\":".into(),
            sequence: 0,
            step_index: 0,
            tool_name: "save".into(),
            turn_id: "turn_0".into(),
        })
    }

    fn reasoning_appended(delta: &str) -> StreamEventBody {
        StreamEventBody::ReasoningAppended(ReasoningAppendedData {
            reasoning_delta: delta.into(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".into(),
        })
    }

    fn message_completed(message: Option<&str>) -> StreamEventBody {
        StreamEventBody::MessageCompleted(MessageCompletedData {
            finish_reason: AssistantStepFinishReason::ToolCalls,
            message: message.map(str::to_string),
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".into(),
        })
    }

    fn input_requested() -> StreamEventBody {
        StreamEventBody::InputRequested(InputRequestedData {
            requests: Vec::new(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".into(),
        })
    }

    fn turn_completed() -> StreamEventBody {
        StreamEventBody::TurnCompleted(TurnCompletedData {
            sequence: 0,
            turn_id: "turn_0".into(),
        })
    }

    fn step_failed() -> StreamEventBody {
        StreamEventBody::StepFailed(StepFailedData {
            code: "MODEL_CALL_FAILED".into(),
            details: None,
            message: "Failed".into(),
            sequence: 0,
            step_index: 0,
            turn_id: "turn_0".into(),
        })
    }

    fn is_steered(result: HarnessResult<()>) -> bool {
        matches!(result, Err(HarnessError::GenerationSteered))
    }

    /// eve's listener: a correction arriving while the model call is pending cancels the signal
    /// the model call observes right away, without waiting for the next emitted event.
    #[tokio::test]
    async fn a_correction_during_a_pending_model_call_cancels_its_signal() {
        let steering = CancelToken::new();
        let generation = GenerationSteering::new(None, Some(steering.clone()), false);
        generation.begin().expect("not yet steered");
        let signal = generation.signal.clone();
        let pending = tokio::spawn(async move { signal.cancelled().await });
        tokio::task::yield_now().await;
        assert!(!pending.is_finished());

        steering.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(5), pending)
            .await
            .expect("the pending call observes steering")
            .unwrap();
        assert!(generation.interrupted());
        assert!(matches!(
            generation.check(),
            Err(HarnessError::GenerationSteered)
        ));
    }

    /// Steering after output started leaves the generation alone, listener or not.
    #[tokio::test]
    async fn a_correction_after_output_started_does_not_interrupt() {
        let steering = CancelToken::new();
        let generation = GenerationSteering::new(None, Some(steering.clone()), false);
        generation.begin().expect("not yet steered");
        generation
            .before_event(&message_appended("Answer"))
            .expect("emitted");
        steering.cancel();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(!generation.interrupted());
        assert!(!generation.signal.is_cancelled());
    }

    #[test]
    fn observes_a_correction_received_before_generation_starts() {
        let steering = CancelToken::new();
        steering.cancel();
        let generation = GenerationSteering::new(None, Some(steering), false);

        let error = generation.begin().expect_err("generation is superseded");
        assert!(matches!(error, HarnessError::GenerationSteered));
        assert!(error.to_string().contains("superseded"), "{error}");
    }

    #[test]
    fn reasoning_does_not_protect_the_request_and_late_text_cannot_escape_after_steering() {
        let steering = CancelToken::new();
        let generation = GenerationSteering::new(None, Some(steering.clone()), false);
        generation.begin().expect("started");
        generation
            .before_event(&reasoning_appended("Thinking"))
            .expect("reasoning is unprotected");
        generation
            .before_event(&message_completed(None))
            .expect("an empty completion is unprotected");

        steering.cancel();
        generation.poll_steering();

        assert!(is_steered(
            generation.before_event(&message_appended("Stale"))
        ));
        assert!(is_steered(generation.protect_tool_execution()));
    }

    /// Each phase protects the in-flight generation from steering but never from cancellation.
    fn preserves_work_after(phase: &str) {
        let steering = CancelToken::new();
        let cancellation = CancelToken::new();
        let generation = GenerationSteering::new(
            Some(cancellation.clone()),
            Some(steering.clone()),
            phase == "prior text",
        );
        generation.begin().expect("started");
        match phase {
            "text" => generation
                .before_event(&message_appended("Answer"))
                .expect("emitted"),
            "tool" => generation.protect_tool_execution().expect("protected"),
            "streamed input" => generation.before_event(&local_input()).expect("published"),
            "request" => generation
                .before_event(&input_requested())
                .expect("emitted"),
            "completion" => generation.before_event(&turn_completed()).expect("emitted"),
            "failure" => generation.before_event(&step_failed()).expect("emitted"),
            _ => {}
        }

        steering.cancel();
        generation.poll_steering();
        assert!(!generation.signal.is_cancelled(), "{phase}");
        assert!(!generation.interrupted(), "{phase}");

        cancellation.cancel();
        assert!(generation.signal.is_cancelled(), "{phase}");
    }

    #[test]
    fn preserves_work_after_each_protected_phase_but_still_permits_explicit_cancellation() {
        for phase in [
            "text",
            "prior text",
            "tool",
            "streamed input",
            "request",
            "completion",
            "failure",
        ] {
            preserves_work_after(phase);
        }
    }

    #[test]
    fn local_input_protection_does_not_mark_output_or_protect_a_later_generation() {
        let steering = CancelToken::new();
        let generation = GenerationSteering::new(None, Some(steering.clone()), false);
        generation.begin().unwrap();
        generation.before_event(&local_input()).unwrap();
        steering.cancel();
        generation.poll_steering();
        assert!(!generation.interrupted());
        assert!(!generation.output_started());

        let later_steering = CancelToken::new();
        let later = GenerationSteering::new(
            None,
            Some(later_steering.clone()),
            generation.output_started(),
        );
        later.begin().unwrap();
        later_steering.cancel();
        later.poll_steering();
        assert!(later.interrupted());
    }

    #[test]
    fn late_local_input_cannot_revive_an_already_interrupted_generation() {
        let steering = CancelToken::new();
        let generation = GenerationSteering::new(None, Some(steering.clone()), false);
        generation.begin().unwrap();
        steering.cancel();
        generation.poll_steering();
        assert!(is_steered(generation.before_event(&local_input())));
        assert!(!generation.effects_started.load(Ordering::Acquire));
    }
}
