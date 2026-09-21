//! The [`adam_session::SessionEventSinkExtensions`] adapter.
//!
//! eve publishes native lifecycle events by *wrapping* the harness's `handleEvent`. adam's
//! session already has one place every event passes through after it is durably written -- the
//! session event sink's `observe` hook -- and events the session emits outside a harness step
//! (`session.completed`, `session.waiting`, the authorization completions) only pass through
//! there. So the wrapper is installed on the sink instead of on the harness emit: one publisher,
//! every event, no double publication.

use std::sync::Arc;

use adam_context::SharedContext;
use adam_context::container::scoped;
use adam_definitions::BoxFuture;
use adam_harness::types::HarnessEmitFn;
use adam_protocol::{ModelMessage, StreamEvent};
use adam_session::error::SessionResult;
use adam_session::session::event_sink::SessionEventSinkExtensions;
use parking_lot::Mutex;

/// Routes every durably written event to the instrumentation publisher installed for the step.
#[derive(Default)]
pub struct SessionInstrumentationSink {
    publisher: Mutex<Option<HarnessEmitFn>>,
}

impl SessionInstrumentationSink {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Installs the publisher for the step that is about to run.
    pub fn install(&self, publisher: HarnessEmitFn) {
        *self.publisher.lock() = Some(publisher);
    }

    /// Releases the publisher once the step has settled.
    pub fn clear(&self) {
        *self.publisher.lock() = None;
    }
}

impl SessionEventSinkExtensions for SessionInstrumentationSink {
    fn observe<'a>(
        &'a self,
        ctx: &'a SharedContext,
        event: &'a StreamEvent,
        _messages: Option<&'a [ModelMessage]>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        let publisher = self.publisher.lock().clone();
        let ctx = ctx.clone();
        Box::pin(async move {
            if let Some(publisher) = publisher {
                // The durable trace state lives on the session's own context, and some events
                // reach the sink from a task that is not inside the step's context scope (the
                // model stream pump, for one), so the publisher is re-scoped here rather than
                // relying on whatever ambient scope the emitting task happened to carry.
                //
                // Instrumentation is observe-only: a provider failure is logged by the bus and
                // must never fail the turn, so the publisher's own result is discarded.
                let _ = scoped(ctx, publisher(event.body.clone(), None)).await;
            }
            Ok(())
        })
    }
}
