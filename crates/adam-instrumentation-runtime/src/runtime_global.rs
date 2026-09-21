//! The process-wide instrumentation runtime slot (`instrumentation/runtime-global.ts`).
//!
//! eve hangs the runtime off a `Symbol.for("eve.instrumentation-runtime")` global so every
//! execution surface in the worker reaches the same bus. adam uses a process-wide
//! [`parking_lot::RwLock`] slot for the same reason: the runtime is installed once at boot and
//! read from wherever a session, a background task or a coordination step needs it.

use std::sync::Arc;

use parking_lot::RwLock;

use crate::runtime::InstrumentationRuntime;

static INSTRUMENTATION_RUNTIME: RwLock<Option<Arc<InstrumentationRuntime>>> = RwLock::new(None);

/// Registers the process instrumentation runtime before agent execution begins.
///
/// Ownership stays stable when initialization is attempted more than once: the already-registered
/// runtime keeps its identity and only adopts the newcomer's OTel settings.
pub fn register_instrumentation_runtime(
    runtime: Arc<InstrumentationRuntime>,
) -> Arc<InstrumentationRuntime> {
    let mut slot = INSTRUMENTATION_RUNTIME.write();
    if let Some(existing) = slot.as_ref() {
        existing.set_otel_settings(runtime.otel_settings());
        return existing.clone();
    }
    *slot = Some(runtime.clone());
    runtime
}

pub fn get_instrumentation_runtime() -> Option<Arc<InstrumentationRuntime>> {
    INSTRUMENTATION_RUNTIME.read().clone()
}

/// Drops the registered runtime. eve has no equivalent -- a worker process owns one runtime for
/// its whole life -- but a test process runs many, so the slot has to be releasable.
#[doc(hidden)]
pub fn reset_instrumentation_runtime() {
    *INSTRUMENTATION_RUNTIME.write() = None;
}
