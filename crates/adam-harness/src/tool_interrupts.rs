//! Per-step holding pen for the full interrupt signal a tool returns from `execute`
//! (`harness/tool-interrupts.ts`). Virtual context: never serialized, wiped each step.

use adam_context::{ContextContainer, ContextReaderExt};
use indexmap::IndexMap;

use crate::authorization::AuthorizationSignal;

adam_context::context_key!(
    transient
    pub static PENDING_TOOL_INTERRUPTS_KEY: IndexMap<String, AuthorizationSignal> = "eve.pendingToolInterrupts"
);

/// Stashes a tool's full interrupt signal under its `tool_call_id` for the current step.
pub fn stash_tool_interrupt(
    ctx: &mut ContextContainer,
    tool_call_id: &str,
    signal: AuthorizationSignal,
) {
    let mut existing = ctx
        .get(&PENDING_TOOL_INTERRUPTS_KEY)
        .cloned()
        .unwrap_or_default();
    existing.insert(tool_call_id.to_string(), signal);
    ctx.set_virtual_context(&PENDING_TOOL_INTERRUPTS_KEY, existing);
}

/// Reads the full interrupt signal stashed for `tool_call_id`, if any.
pub fn read_tool_interrupt(
    ctx: &ContextContainer,
    tool_call_id: &str,
) -> Option<AuthorizationSignal> {
    ctx.get(&PENDING_TOOL_INTERRUPTS_KEY)?
        .get(tool_call_id)
        .cloned()
}

/// Reads the stashed signal from the ambient context, when one is active.
pub fn read_ambient_tool_interrupt(tool_call_id: &str) -> Option<AuthorizationSignal> {
    let ctx = adam_context::current_context()?;
    let guard = ctx.lock();
    read_tool_interrupt(&guard, tool_call_id)
}
