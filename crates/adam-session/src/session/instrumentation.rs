//! The host-installed session instrumentation hook.
//!
//! `adam-instrumentation-runtime` sits *above* this crate (it binds the harness, the runtime and
//! the session together), so the session cannot call it directly. Instead the facade installs a
//! [`SessionInstrumentationInstaller`] at boot and every durable turn step asks it to bind
//! itself; a deployment with no instrumentation installed pays one `Option` read per step.
//!
//! This mirrors eve's `getInstrumentationRuntime()` global: the runtime is installed once per
//! process and read from wherever a session runs.

use std::sync::Arc;

use adam_context::SharedContext;
use adam_definitions::BoxFuture;
use adam_harness::types::{HandleEventFn, HarnessInstrumentation};
use adam_protocol::{JsonObject, JsonValue, TaskView};
use parking_lot::RwLock;

use crate::session::event_sink::SessionEventSinkExtensions;

/// What one durable turn step tells the installer about itself.
pub struct BindSessionInstrumentationInput<'a> {
    pub ctx: &'a SharedContext,
    pub agent_name: &'a str,
    pub root_session_id: &'a str,
    pub session_id: &'a str,
    /// The deployment environment label stamped on spans (`eve.environment`).
    pub environment: &'a str,
    /// adam's own version, reported as `eve.version`.
    pub adam_version: &'a str,
    /// Whether this step carries model input (a step that only clears or compacts does not open a
    /// turn span).
    pub has_input: bool,
    pub session_state: Option<&'a JsonObject>,
}

/// What the installer hands back for one step.
#[derive(Default)]
pub struct BoundSessionInstrumentation {
    /// Installed on [`adam_harness::types::ToolLoopHarnessConfig::instrumentation`].
    pub harness: Option<Arc<dyn HarnessInstrumentation>>,
    /// Installed on the session event sink.
    pub extensions: Option<Arc<dyn SessionEventSinkExtensions>>,
    /// A session-state entry the step must carry so a worker retry re-parents onto the same turn
    /// span (`TURN_TRACE_STATE_KEY`).
    pub session_state_patch: Option<(String, JsonValue)>,
    /// Closes the step's spans. Called once the step settles, success or failure.
    pub finish: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl BoundSessionInstrumentation {
    pub fn finish(&self) {
        if let Some(finish) = &self.finish {
            finish();
        }
    }
}

/// What a parent tells the installer when it accepts terminal background-task views
/// (`recordTerminalTaskViewsStep`'s `settleBackgroundTaskActions`).
pub struct PublishBackgroundTaskSettlementsInput<'a> {
    /// The parent's live context. Binding may write to it (the conversation id), so the caller
    /// re-serializes it when the installer reports it bound.
    pub ctx: &'a SharedContext,
    pub agent_name: &'a str,
    pub root_session_id: &'a str,
    pub session_id: &'a str,
    /// When the parent accepted the views; `None` lets the runtime read its own clock.
    pub accepted_at_ms: Option<f64>,
    /// The accepted terminal views, in acceptance order.
    pub views: &'a [TaskView],
}

/// What an out-of-turn terminal event tells the installer (`emitTerminalSessionEvent`'s
/// `bindSessionInstrumentation` input plus its `createHandleEvent({ handleEvent, turnId })`).
pub struct BindTerminalSessionEventInput<'a> {
    /// The session's restored context; the wrapped handler runs inside it.
    pub ctx: &'a SharedContext,
    pub agent_name: &'a str,
    pub root_session_id: &'a str,
    pub session_id: &'a str,
    /// The turn the terminal event settles, when one was running.
    pub turn_id: Option<&'a str>,
    /// Delivers the event to the channel adapter and the durable session stream.
    pub handle_event: HandleEventFn,
}

/// The installer's wrapper around one terminal event's delivery.
pub struct BoundTerminalSessionEvent {
    /// `handle_event` wrapped by the instrumentation lifecycle (or the original handler, when the
    /// runtime bound but had nothing to wrap it with).
    pub handle_event: HandleEventFn,
    /// Flushes the runtime once the event was handled (`instrumentation.flush()`).
    pub flush: Arc<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>,
}

/// Binds the process instrumentation runtime to one durable turn step.
pub trait SessionInstrumentationInstaller: Send + Sync {
    /// Allocates a new session's trace seed as its run context is built, before the context is
    /// serialized into the session workflow (`initializeSessionInstrumentation`). The default
    /// records that the session is not traced.
    fn initialize_session(&self, agent_name: &str, ctx: &mut adam_context::ContextContainer) {
        let _ = agent_name;
        ctx.set(&adam_context::keys::OTEL_TRACE_ENABLED_KEY, false);
    }

    fn bind<'a>(
        &'a self,
        input: BindSessionInstrumentationInput<'a>,
    ) -> BoxFuture<'a, BoundSessionInstrumentation>;

    /// Settles the actions whose model-facing result was an admitted background-task receipt,
    /// then flushes (`bindSessionInstrumentation(...)?.publishBackgroundTaskSettlements` +
    /// `flush`).
    ///
    /// Resolves `true` when the runtime bound to the session (the caller must then re-serialize
    /// `ctx`), `false` when there was nothing to bind to. The default binds nothing.
    fn publish_background_task_settlements<'a>(
        &'a self,
        input: PublishBackgroundTaskSettlementsInput<'a>,
    ) -> BoxFuture<'a, bool> {
        let _ = input;
        Box::pin(async { false })
    }

    /// Binds the runtime to an out-of-turn terminal `session.completed`/`session.failed`
    /// (`bindSessionInstrumentation(...)?.createHandleEvent({ handleEvent, turnId })`), so the
    /// event passes through the same lifecycle as a turn step's events and the runtime is flushed
    /// after it.
    ///
    /// `None` when there is no runtime to bind to: the caller delivers through its own handler
    /// and flushes nothing. The default binds nothing.
    fn bind_terminal_session_event(
        &self,
        input: BindTerminalSessionEventInput<'_>,
    ) -> Option<BoundTerminalSessionEvent> {
        let _ = input;
        None
    }
}

static INSTALLER: RwLock<Option<Arc<dyn SessionInstrumentationInstaller>>> = RwLock::new(None);

/// Installs the process-wide session instrumentation installer. Called once at boot.
pub fn install_session_instrumentation(installer: Arc<dyn SessionInstrumentationInstaller>) {
    *INSTALLER.write() = Some(installer);
}

pub fn session_instrumentation_installer() -> Option<Arc<dyn SessionInstrumentationInstaller>> {
    INSTALLER.read().clone()
}

/// Drops the installed installer. Tests run many deployments in one process; a worker runs one.
#[doc(hidden)]
pub fn reset_session_instrumentation() {
    *INSTALLER.write() = None;
}
