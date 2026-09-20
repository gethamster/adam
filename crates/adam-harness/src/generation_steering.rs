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
        Self {
            controller,
            steering,
            signal,
            active: Arc::new(AtomicBool::new(false)),
            effects_started: Arc::new(AtomicBool::new(false)),
            output_started: Arc::new(AtomicBool::new(output_started)),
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
        // Published requests and terminal events must finish committing.
        if matches!(
            event,
            StreamEventBody::InputRequested(_)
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
