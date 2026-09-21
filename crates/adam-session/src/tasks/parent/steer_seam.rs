//! The seam the background tool executor steers an already-claimed agent through
//! (`execution/tools/subagent/steer.ts` as `tool-execution.ts` sees it).
//!
//! A second background call naming an agent that is already working steers that agent's active
//! turn instead of starting a new task. Dispatching to the claimed address is `adam-subagents`'
//! job, and that crate sits above this one, so it registers its implementation here once at boot.

use std::sync::Arc;

use adam_context::SharedContext;
use adam_definitions::BoxFuture;
use adam_harness::handles::store::AgentHandle;
use adam_harness::types::HarnessSession;
use adam_protocol::JsonObject;

/// Steers one claimed background agent (`steerBackgroundAgent`).
pub trait BackgroundAgentSteerer: Send + Sync {
    fn steer<'a>(
        &'a self,
        ctx: &'a SharedContext,
        handle: &'a AgentHandle,
        call_id: &'a str,
        input: &'a JsonObject,
        session: &'a HarnessSession,
    ) -> BoxFuture<'a, Result<(), String>>;
}

static STEERER: std::sync::RwLock<Option<Arc<dyn BackgroundAgentSteerer>>> =
    std::sync::RwLock::new(None);

/// Registers the process-wide steerer. Called once at boot by `adam-subagents`.
pub fn set_background_agent_steerer(steerer: Arc<dyn BackgroundAgentSteerer>) {
    *STEERER.write().unwrap_or_else(|error| error.into_inner()) = Some(steerer);
}

/// Clears the process-wide steerer (tests).
pub fn clear_background_agent_steerer() {
    *STEERER.write().unwrap_or_else(|error| error.into_inner()) = None;
}

/// The registered steerer, when one exists.
pub fn background_agent_steerer() -> Option<Arc<dyn BackgroundAgentSteerer>> {
    STEERER
        .read()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}
